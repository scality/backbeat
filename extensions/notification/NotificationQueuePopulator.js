const assert = require('assert');
const util = require('util');

const { mpuBucketPrefix, supportedNotificationEvents } = require('@scality/arsenal').constants;
const configUtil = require('./utils/config');
const safeJsonParse = require('../../lib/util/safeJsonParse');
const { extractBaseKey, isShadowedMaster } = require('../../lib/util/versioning');
const messageUtil = require('./utils/message');
const { logSkipTenantRulesSwitch } = require('./switchSource');
const notifConstants = require('./constants');
const QueuePopulatorExtension =
    require('../../lib/queuePopulator/QueuePopulatorExtension');
const { traceHeadersFromEntry } = require('@scality/arsenal/build/lib/tracing').kafka;

class NotificationQueuePopulator extends QueuePopulatorExtension {
    /**
     * @constructor
     * @param {Object} params - constructor params
     * @param {Object} params.config - notification configuration object
     * @param {Logger} params.logger - logger object
     * @param {Object} params.bnConfigManager - bucket notification config
     * manager
     */
    constructor(params) {
        super(params);
        this.notificationConfig = params.config;
        this.bnConfigManager = params.bnConfigManager;
        assert(this.bnConfigManager, 'bucket notification configuration manager'
            + ' is not set');
        logSkipTenantRulesSwitch(this.notificationConfig, this.log);
        // callbackify functions
        this._processObjectEntryCb = util.callbackify(this._processObjectEntry).bind(this);
        this._metricsStore = params.metricsHandler;
    }

    /**
     * Check if bucket entry based on bucket and key params
     *
     * @param {String} bucket - bucket
     * @param {String} key - object key
     * @return {boolean} - true if bucket entry
     */
    _isBucketEntry(bucket, key) {
        return ((bucket.toLowerCase() === this.notificationConfig.bucketMetastore && !!key)
            || key === undefined);
    }

    /**
     * Get bucket attributes from log entry
     *
     * @param {Object} value - log entry object
     * @return {Object|undefined} - bucket attributes if available
     */
    _getBucketAttributes(value) {
        if (value && value.attributes) {
            const { error, result } = safeJsonParse(value.attributes);
            if (error) {
                return undefined;
            }
            return result;
        }
        return undefined;
    }

    /**
     * Get bucket name from bucket attributes
     *
     * @param {Object} attributes - bucket attributes from log entry
     * @return {String|undefined} - bucket name if available
     */
    _getBucketNameFromAttributes(attributes) {
        if (attributes && attributes.name) {
            return attributes.name;
        }
        return undefined;
    }

    /**
     * Get notification configuration from bucket attributes
     *
     * @param {Object} attributes - bucket attributes from log entry
     * @return {Object|undefined} - notification configuration if available
     */
    _getBucketNotificationConfiguration(attributes) {
        if (attributes && attributes.notificationConfiguration) {
            return attributes.notificationConfiguration;
        }
        return undefined;
    }

    /**
     * Process bucket entry from the log
     *
     * @param {string} bucket - bucket name from log entry
     * @param {Object} value - log entry object
     * @return {undefined}
     */
    _processBucketEntry(bucket, value) {
        const attributes = this._getBucketAttributes(value);
        const bucketName = this._getBucketNameFromAttributes(attributes);
        const notificationConfiguration
            = this._getBucketNotificationConfiguration(attributes);
        if (notificationConfiguration &&
            Object.keys(notificationConfiguration).length > 0) {
            const bnConfig = {
                bucket: bucketName,
                notificationConfiguration,
            };
            // bucket notification config is available, update node
            this.bnConfigManager.setConfig(bucketName, bnConfig);
            return undefined;
        }
        // bucket was deleter or notification conf has been removed, so remove zk node
        this.bnConfigManager.removeConfig(bucketName || bucket);
        return undefined;
    }

    /**
     * Returns the correct versionId
     * to display according to the
     * versioning state of the object
     * @param {Object} value log entry object
     * @param {Object} overheadFields - extra fields
     * @param {Object} overheadFields.versionId - object versionId
     * @return {String} versionId
     */
    _getVersionId(value, overheadFields) {
        const versionId = value.versionId || (overheadFields && overheadFields.versionId);
        const isNullVersion = value.isNull;
        const isVersioned = !!versionId;
        // Versioning suspended objects have
        // a versionId, however it is internal
        // and should not be used to get the object
        if (isNullVersion || !isVersioned) {
            return null;
        } else {
            return versionId;
        }
    }

    /**
     * Decides if we should process the entry: one write yields both a master
     * and a version event for a versioned object, and a single notification
     * is expected.
     *
     * @param {String} key object key
     * @param {Object} value object metadata
     * @return {boolean} - true if entry is valid
     */
    _shouldProcessEntry(key, value) {
        return !isShadowedMaster(key, value);
    }

    /**
     * Notification rules are normally verified when setting the notification
     * configuration (even for wildcards), however we need an explicit check at
     * this level to filter out non standard events that might be valid for one
     * of the wildcard rules set.
     * @param {String} eventType - notification event type
     * @returns {boolean} - true if notification is supported
     */
    _isNotificationEventSupported(eventType) {
        return supportedNotificationEvents.has(eventType);
    }

    /**
     * Returns the dateTime of the event
     * based on the event message property if existent
     * or overhead fields
     * @param {ObjectMD} value object metadata
     * @param {Object} overheadFields overhead fields
     * @param {Object} overheadFields.commitTimestamp - Kafka commit timestamp
     * @param {Object} overheadFields.opTimestamp - MongoDB operation timestamp
     * @returns {string} dateTime of the event
     */
    _getEventDateTime(value, overheadFields) {
        if (overheadFields) {
            return overheadFields.opTimestamp || overheadFields.commitTimestamp || null;
        }
        return (value && value[notifConstants.eventMessageProperty.dateTime]) || null;
    }

    /**
     * Process object entry from the log
     *
     * @param {String} bucket - bucket
     * @param {String} key - object key
     * @param {Object} value - log entry object
     * @param {String} type - log entry type
     * @param {Object} overheadFields - extra fields
     * @param {Object} overheadFields.commitTimestamp - Kafka commit timestamp
     * @param {Object} overheadFields.opTimestamp - MongoDB operation timestamp
     * @return {undefined}
     */
    async _processObjectEntry(bucket, key, value, type, overheadFields) {
        try {
            this._metricsStore.notifEvent();
            if (!this._shouldProcessEntry(key, value)) {
                return undefined;
            }
            const { eventMessageProperty, deleteEvent } = notifConstants;
            // Delete can have an overheadField originOp that should be used for lifecycle expiration (on metadata)
            // This takes precedence over the originOp from the value object
            let eventType = overheadFields?.[eventMessageProperty.eventType] || value[eventMessageProperty.eventType];
            if (eventType === undefined && type === 'del') {
                eventType = deleteEvent;
            }
            if (!this._isNotificationEventSupported(eventType)) {
                return undefined;
            }
            const baseKey = extractBaseKey(key);
            const versionId = this._getVersionId(value, overheadFields);
            const dateTime = this._getEventDateTime(value, overheadFields);
            const config = await this.bnConfigManager.getConfig(bucket);
            if (config && Object.keys(config).length > 0) {
                const ent = {
                    bucket,
                    key: baseKey,
                    eventType,
                    versionId,
                    dateTime,
                };
                this.log.debug('validating entry', {
                    method: 'NotificationQueuePopulator._processObjectEntry',
                    bucket,
                    key,
                    eventType,
                });
                const pushedToTopic = new Map();
                // validate and push kafka message foreach destination topic
                this.notificationConfig.destinations.forEach(destination => {
                    const topic = destination.internalTopic ||
                        this.notificationConfig.topic;
                    // avoid pushing a message multiple times to the
                    // same internal topic
                    if (pushedToTopic[topic]) {
                        return undefined;
                    }
                    // get destination specific notification config
                    const queueConfig = configUtil.filterRulesByDestination(
                        config.notificationConfiguration.queueConfig,
                        destination.resource,
                        this.notificationConfig.skipTenantRules,
                    );
                    if (!queueConfig.length) {
                        // skip, if there is no config for the current
                        // destination resource
                        return undefined;
                    }
                    // pass only destination resource specific config to
                    // validate entry
                    const destConfig = {
                        bucket,
                        notificationConfiguration: {
                            queueConfig,
                        },
                    };
                    const { isValid, matchingConfig } = configUtil.validateEntry(destConfig, ent);
                    if (isValid) {
                        const message
                            = messageUtil.addLogAttributes(value, ent);
                        this.log.info('publishing message', {
                            method: 'NotificationQueuePopulator._processObjectEntry',
                            bucket,
                            key: message.key,
                            versionId,
                            eventType,
                            eventTime: message.dateTime,
                            matchingConfig,
                        });
                        const traceHeaders = traceHeadersFromEntry(value);
                        this.publish(topic,
                            // keeping all messages for same object
                            // in the same partition to keep the order.
                            // here we use the object name and not the
                            // "_id" which also includes the versionId
                            `${bucket}/${message.key}`,
                            JSON.stringify(message),
                            undefined,
                            traceHeaders);
                        // keep track of internal topics we have pushed to
                        pushedToTopic[topic] = true;
                    }
                    return undefined;
                });
            }
            // skip if there is no bucket notification configuration
            return undefined;
        } catch (error) {
            this.log.error('Error processing object entry', {
                method: 'NotificationQueuePopulator._processObjectEntry',
                bucket,
                key,
                error: error.message,
            });
            throw error;
        }
    }

    /**
     * filter
     *
     * @param {Object} entry - log entry
     * @param {Function} cb - callback
     * @return {undefined} Promise|undefined
     */
    filterAsync(entry, cb) {
        const { bucket, key, type, overheadFields } = entry;
        const value = entry.value || '{}';
        const { error, result } = safeJsonParse(value);
        // ignore if entry's value is not valid
        if (error) {
            this.log.error('could not parse log entry', { value, error });
            return cb();
        }
        // ignore mpu's or if the entry has no bucket
        if (!bucket || (key && key.startsWith(mpuBucketPrefix))) {
            return cb();
        }
        // ignore internal buckets
        if (bucket.includes('..')) {
            this.log.trace('skipping internal bucket entry', { bucket });
            return cb();
        }
        // bucket notification configuration updates
        if (bucket && result && this._isBucketEntry(bucket, key)) {
            this._processBucketEntry(key, result);
            return cb();
        }
        // object entry processing - filter and publish
        if (key && result) {
            return this._processObjectEntryCb(bucket, key, result, type, overheadFields, cb);
        }
        return cb();
    }
}

module.exports = NotificationQueuePopulator;
