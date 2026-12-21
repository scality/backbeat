'use strict';

const { validateEntry } = require('../notification/utils/config');
const { isTenantRule } = require('./tenantRule');

/**
 * Finds the first tenant rule of a bucket that matches an object event.
 *
 * The rules are filtered again although the rule copy holds only tenant rules
 * today: once it also holds global rules, a global rule listed first must not
 * hide a tenant rule that matches. The bucket of the copy is passed to the
 * legacy check, not the bucket of the event, so rules of another bucket never
 * match.
 *
 * @param {Object} [bucketRules] - the rule copy of the bucket:
 * `{ bucket, notificationConfiguration: { queueConfig } }`
 * @param {Object} event - the object event
 * @param {string} event.bucket - bucket of the object
 * @param {string} event.key - key of the object
 * @param {string} event.eventType - S3 event type
 * @param {string} event.versionId - version id of the object
 * @param {string} event.dateTime - time of the event
 * @returns {Object|null} the first tenant rule that matches, or null
 */
function resolveTenantRule(bucketRules, event) {
    const queueConfig = bucketRules?.notificationConfiguration?.queueConfig;
    if (!Array.isArray(queueConfig)) {
        return null;
    }
    const tenantRules = queueConfig.filter(isTenantRule);
    const result = validateEntry({
        bucket: bucketRules.bucket,
        notificationConfiguration: { queueConfig: tenantRules },
    }, event);
    return result.isValid ? result.matchingConfig : null;
}

module.exports = { resolveTenantRule };
