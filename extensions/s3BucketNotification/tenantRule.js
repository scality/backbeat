'use strict';

const { NotificationDestination } = require('@scality/arsenal').models;

/**
 * Tells a rule of a tenant destination from a rule of a global one.
 *
 * @param {Object} [rule] - one rule of a bucket notification configuration
 * @returns {boolean} true when the ARN of the rule parses and holds an account
 */
function isTenantRule(rule) {
    const destination = NotificationDestination.parseArn(rule?.queueArn);
    return destination !== null && !NotificationDestination.isGlobal(destination);
}

module.exports = { isTenantRule };
