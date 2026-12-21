'use strict';

const assert = require('assert');

const { tenantArn, globalArn, buildRule } = require('./utils');

const otherTenantArn = 'arn:scality:bucketnotif::123456789012:destination2';

function buildBucketRules(bucket, rules) {
    return { bucket, notificationConfiguration: { queueConfig: rules } };
}

function buildEvent(overrides) {
    return {
        bucket: 'b1',
        key: 'doc/k1',
        eventType: 's3:ObjectCreated:Put',
        versionId: 'v1',
        dateTime: '2026-12-21T10:00:00.000Z',
        ...overrides,
    };
}

describe('resolveTenantRule', () => {
    let resolveTenantRule;

    // loaded here, so that a load failure fails only the tests that need it
    before(() => {
        ({ resolveTenantRule } = require('../../../extensions/s3BucketNotification/resolveTenantRule'));
    });

    it('should return the tenant rule that matches', () => {
        const rule = buildRule({ arn: tenantArn, id: 'tenant' });
        const result = resolveTenantRule(buildBucketRules('b1', [rule]), buildEvent());
        assert.strictEqual(result, rule);
    });

    it('should return nothing when only a global rule matches', () => {
        const rules = [buildRule({ arn: globalArn, id: 'global' })];
        const result = resolveTenantRule(buildBucketRules('b1', rules), buildEvent());
        assert.strictEqual(result, null);
    });

    it('should return the tenant rule behind a global rule that also matches', () => {
        const tenant = buildRule({ arn: tenantArn, id: 'tenant' });
        const rules = [buildRule({ arn: globalArn, id: 'global' }), tenant];
        const result = resolveTenantRule(buildBucketRules('b1', rules), buildEvent());
        assert.strictEqual(result, tenant);
    });

    it('should return the first of two tenant rules that match', () => {
        const first = buildRule({ arn: tenantArn, id: 'first' });
        const second = buildRule({ arn: otherTenantArn, id: 'second' });
        const result = resolveTenantRule(buildBucketRules('b1', [first, second]), buildEvent());
        assert.strictEqual(result, first);
    });

    it('should return nothing when a filter rule does not match', () => {
        const rule = buildRule({
            filterRules: [{ name: 'prefix', value: 'img/' }],
        });
        const result = resolveTenantRule(buildBucketRules('b1', [rule]), buildEvent({ key: 'doc/k1' }));
        assert.strictEqual(result, null);
    });

    it('should return nothing for an event of another bucket', () => {
        const rules = [buildRule()];
        const result = resolveTenantRule(buildBucketRules('b2', rules), buildEvent({ bucket: 'b1' }));
        assert.strictEqual(result, null);
    });

    [
        ['no bucketRules', undefined],
        ['no notificationConfiguration', { bucket: 'b1' }],
        ['no queueConfig', { bucket: 'b1', notificationConfiguration: {} }],
        ['an empty queueConfig', buildBucketRules('b1', [])],
    ].forEach(([name, bucketRules]) => {
        it(`should return nothing for a bucket with no rules: ${name}`, () => {
            assert.strictEqual(resolveTenantRule(bucketRules, buildEvent()), null);
        });
    });
});
