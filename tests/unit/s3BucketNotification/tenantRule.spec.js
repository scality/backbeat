'use strict';

const assert = require('assert');

const { tenantArn, globalArn, buildRule } = require('./utils');

describe('isTenantRule', () => {
    let isTenantRule;

    // loaded here, so that a load failure fails only the tests that need it
    before(() => {
        ({ isTenantRule } = require('../../../extensions/s3BucketNotification/tenantRule'));
    });

    it('should accept a rule whose ARN holds an account', () => {
        assert.strictEqual(isTenantRule(buildRule({ arn: tenantArn })), true);
    });

    it('should refuse a rule whose ARN has an empty account field', () => {
        assert.strictEqual(isTenantRule(buildRule({ arn: globalArn })), false);
    });

    [
        ['a 5-digit account', buildRule({ arn: 'arn:scality:bucketnotif::12345:destination1' })],
        ['a region', buildRule({ arn: 'arn:scality:bucketnotif:us-east-1:123456789012:destination1' })],
        ['5 fields', buildRule({ arn: 'arn:scality:bucketnotif:123456789012:destination1' })],
        ['another service', buildRule({ arn: 'arn:aws:sqs::123456789012:queue1' })],
        ['no queueArn', { id: 'rule1', events: ['s3:ObjectCreated:*'] }],
        ['no rule', undefined],
    ].forEach(([name, rule]) => {
        it(`should refuse a rule whose ARN the parser rejects: ${name}`, () => {
            assert.strictEqual(isTenantRule(rule), false);
        });
    });
});
