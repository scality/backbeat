'use strict';

const tenantArn = 'arn:scality:bucketnotif::123456789012:destination1';

/**
 * Builds a message as the S3 bucket notification populator publishes it,
 * for an object created in bucket `b1` with key `k1`.
 *
 * @param {Object} [overrides] - fields that replace or extend the default
 * @returns {Object} the message
 */
function buildTenantEvent(overrides = {}) {
    return {
        bucket: 'b1',
        key: 'k1',
        eventType: 's3:ObjectCreated:Put',
        versionId: null,
        dateTime: '2026-01-01T00:00:00.000Z',
        region: 'us-east-1',
        size: '5',
        schemaVersion: '5',
        destinationArn: tenantArn,
        configurationId: 'rule1',
        envelopeVersion: 1,
        sequencer: '00000000000004D200000001',
        ...overrides,
    };
}

module.exports = { buildTenantEvent, tenantArn };
