'use strict';

const { constants, errors } = require('@scality/arsenal');
const { traceHeadersFromEntry } = require('@scality/arsenal/build/lib/tracing').kafka;

const QueuePopulatorExtension = require('../../lib/queuePopulator/QueuePopulatorExtension');
const NotificationConfigManager = require('../notification/NotificationConfigManager');
const config = require('../../lib/Config');
const safeJsonParse = require('../../lib/util/safeJsonParse');
const { extractBaseKey, isShadowedMaster } = require('../../lib/util/versioning');
const { addLogAttributes } = require('../notification/utils/message');
const { deleteEvent, eventMessageProperty } = require('../notification/constants');
const { envelopeVersion, ruleStoreConcurrency } = require('./constants');
const {
    isBucketdBucketEntry, readBucketRules, formatSequencer, getVersionId, getEventDateTime,
} = require('./logEntry');
const { resolveTenantRule } = require('./resolveTenantRule');
const { S3BucketNotificationMetrics } = require('./S3BucketNotificationMetrics');
const { findSwitchSource } = require('./switchSource');
const { isTenantRule } = require('./tenantRule');

const { mpuBucketPrefix, supportedNotificationEvents } = constants;

/**
 * Builds the key that orders the messages of one object for one destination:
 * the messages of an object and a destination go to one partition, so a
 * receiver sees them in the order of the log.
 *
 * @param {string} destinationArn - ARN of the destination of the rule
 * @param {string} bucket - bucket of the object
 * @param {string} objectKey - key of the object, without the version part
 * @returns {string} the key
 */
function partitionKey(destinationArn, bucket, objectKey) {
    return `${destinationArn}/${bucket}/${objectKey}`;
}

class S3BucketNotificationQueuePopulator extends QueuePopulatorExtension {
    /**
     * @constructor
     * @param {Object} params - constructor params
     * @param {Object} params.config - extension-specific configuration object
     * @param {Logger} params.logger - logger object
     * @param {Object} params.zkClient - ZooKeeper client of the populator
     */
    constructor(params) {
        super(params);
        // the base class opens its own client in setupZookeeper, which this class replaces,
        // so it keeps the client of the populator under a private name
        this._zkClient = params.zkClient;
        this._ruleStore = null;
        // each message of this extension holds a sequencer from the log position, so a
        // populator runs it only on a log source whose reader gives one
        this.needsLogPosition = true;
        // its rule copy writes under the ZooKeeper path of the process, so a populator
        // does not run it beside another extension that writes the same nodes
        this.ownsRuleStore = true;
        this.log.info('s3BucketNotification switch is on', { source: findSwitchSource(config) });
    }

    /**
     * Builds the own copy of the tenant rules on the ZooKeeper client of the
     * populator. The method has this name because QueuePopulator calls it on
     * each extension before the first batch of the log.
     *
     * @param {function} cb - callback
     * @return {undefined}
     */
    setupZookeeper(cb) {
        this._ruleStore = new NotificationConfigManager({
            zkClient: this._zkClient,
            zkConcurrency: ruleStoreConcurrency,
            logger: this.log,
        });
        this._ruleStore.setup(cb);
    }

    /**
     * Keeps the rules that this process delivers. It delivers to tenant
     * destinations only, and one filter holds that choice so that a later
     * change widens it in one place.
     *
     * @param {Object} [rules] - notification configuration of a bucket
     * @returns {{ queueConfig: Object[] }} the tenant rules, in their order
     */
    _selectStoredRules(rules) {
        const queueConfig = (rules?.queueConfig ?? []).filter(isTenantRule);
        return { queueConfig };
    }

    // The copy in memory changes at once, and the ZooKeeper write follows with retries and
    // no order between a set and a remove. A set that is retried while a later remove runs
    // can bring the node back, and the next start loads it. The next entry of the bucket
    // rewrites the copy, as for the legacy extension.
    _processBucketEntry(name, rules) {
        const stored = this._selectStoredRules(rules);
        if (stored.queueConfig.length !== 0) {
            this._ruleStore.setConfig(name, { bucket: name, notificationConfiguration: stored });
        } else {
            this._ruleStore.removeConfig(name);
        }
    }

    /**
     * Publishes the event of an object entry to the destination of the first
     * tenant rule that matches. It runs inside the filter, so the batch of
     * the log reader is active.
     *
     * @param {Object} entry - log entry
     * @param {Object} value - parsed value of the entry
     * @returns {undefined}
     * @throws {Error} InternalError when the entry has no usable log position
     */
    _processObjectEntry(entry, value) {
        const { bucket, key, type, overheadFields } = entry;
        S3BucketNotificationMetrics.onEventRead(this.log);
        if (isShadowedMaster(key, value)) {
            return;
        }
        // a delete can carry the event type in the overhead fields, which wins over the value
        let eventType = overheadFields?.[eventMessageProperty.eventType] ||
            value[eventMessageProperty.eventType];
        if (eventType === undefined && type === 'del') {
            eventType = deleteEvent;
        }
        if (!supportedNotificationEvents.has(eventType)) {
            return;
        }
        const event = {
            bucket,
            key: extractBaseKey(key),
            eventType,
            versionId: getVersionId(value, overheadFields),
            dateTime: getEventDateTime(value, overheadFields),
        };
        const rule = resolveTenantRule(this._ruleStore.getConfig(bucket), event);
        if (!rule) {
            return;
        }
        // a receiver cannot order or deduplicate a message that has no sequencer, so an entry
        // with no usable position stops the batch before anything is published
        const sequencer = formatSequencer(entry.logPosition);
        if (sequencer === undefined) {
            throw errors.InternalError.customizeDescription('no log position for the entry');
        }
        const message = {
            ...addLogAttributes(value, event),
            destinationArn: rule.queueArn,
            configurationId: rule.id,
            envelopeVersion,
            sequencer,
        };
        this.log.debug('publishing tenant event', {
            bucket, key: event.key, versionId: event.versionId, eventType,
            destinationArn: rule.queueArn, configurationId: rule.id, sequencer,
        });
        this.publish(this.extConfig.topic, partitionKey(rule.queueArn, bucket, event.key),
            JSON.stringify(message), undefined, traceHeadersFromEntry(value));
        S3BucketNotificationMetrics.onEventPublished(this.log);
    }

    /**
     * Reads one entry of the metadata log.
     *
     * @param {Object} entry - log entry
     * @param {function} cb - callback
     * @return {undefined}
     */
    filterAsync(entry, cb) {
        const { bucket, key } = entry;
        const { error, result: value } = safeJsonParse(entry.value || '{}');
        if (error) {
            this.log.error('could not parse log entry', { value: entry.value, error });
            return cb();
        }
        // an internal bucket (any name with two dots, such as the users bucket) holds
        // no rules, and the shadow bucket of a multipart upload never holds rules
        if (!bucket || bucket.startsWith(mpuBucketPrefix) || bucket.includes('..')) {
            return cb();
        }
        if (isBucketdBucketEntry(entry)) {
            const { name, rules, error: rulesError } = readBucketRules(entry, value);
            if (rulesError) {
                // a record that does not parse does not prove that the rules went away
                this.log.error('could not parse bucket attributes', { bucket, error: rulesError });
                return cb();
            }
            this._processBucketEntry(name, rules);
            return cb();
        }
        if (key && value !== null && typeof value === 'object') {
            try {
                this._processObjectEntry(entry, value);
            } catch (err) {
                this.log.error('could not process object entry', {
                    bucket, key, logPosition: entry.logPosition, error: err,
                });
                return cb(err);
            }
        }
        return cb();
    }
}

module.exports = S3BucketNotificationQueuePopulator;
