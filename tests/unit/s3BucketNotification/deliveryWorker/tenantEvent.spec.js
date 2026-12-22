'use strict';

const assert = require('assert');
const sinon = require('sinon');

const { versioning } = require('@scality/arsenal');

const { buildTenantEvent, tenantArn } = require('../../../utils/tenantEventMessage');
const {
    setupEnv, restoreEnv, buildConfig, stubConfigFile, buildRule, buildObjectEntry,
} = require('../utils');

const { encode } = versioning.VersionID;

describe('tenantEvent', () => {
    let tenantEvent;
    let constants;

    // loaded here, so that a missing module fails these tests and no other
    before(() => {
        tenantEvent = require('../../../../extensions/s3BucketNotification/deliveryWorker/tenantEvent');
        constants = require('../../../../extensions/s3BucketNotification/deliveryWorker/constants');
    });

    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        sinon.restore();
        restoreEnv();
    });

    describe('the message of the populator', () => {
        it('should use the message that the populator publishes', () => {
            stubConfigFile(buildConfig({ block: {} }));
            const PopulatorClass = require('../../../../extensions/s3BucketNotification')
                .queuePopulatorExtension();
            const logger = { info: () => {}, error: () => {}, debug: () => {}, warn: () => {}, trace: () => {} };
            const ext = new PopulatorClass({ config: { topic: 't' }, logger, zkClient: null });
            ext._ruleStore = {
                getConfig: () => ({
                    bucket: 'b1',
                    notificationConfiguration: { queueConfig: [buildRule()] },
                }),
            };
            const batch = {};
            ext.setBatch(batch);
            const entry = buildObjectEntry({
                bucket: 'b1',
                key: 'k1',
                value: {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'us-east-1',
                    'content-length': 5,
                    'last-modified': '2026-01-01T00:00:00.000Z',
                    'md-model-version': 5,
                },
                logPosition: { offset: 1234, entryIndex: 1 },
            });
            let published;
            try {
                ext.filterAsync(entry, err => assert.ifError(err));
                published = batch.t;
            } finally {
                ext.unsetBatch();
            }
            assert.strictEqual(published.length, 1);
            assert.deepStrictEqual(JSON.parse(published[0].message), buildTenantEvent());
        });
    });

    describe('buildS3Message', () => {
        it('should build the S3 event of the message', () => {
            const versionId = '98500086134471999999RG001  0';
            const { key, value } = tenantEvent.buildS3Message(buildTenantEvent({ versionId }));
            assert.strictEqual(key, 'b1/k1');
            assert(Buffer.isBuffer(value));
            const { Records: [record] } = JSON.parse(value.toString());
            assert.strictEqual(record.eventName, 's3:ObjectCreated:Put');
            assert.strictEqual(record.eventTime, '2026-01-01T00:00:00.000Z');
            assert.strictEqual(record.awsRegion, 'us-east-1');
            assert.strictEqual(record.s3.configurationId, 'rule1');
            assert.strictEqual(record.s3.bucket.name, 'b1');
            assert.strictEqual(record.s3.object.key, 'k1');
            assert.strictEqual(record.s3.object.size, '5');
            assert.strictEqual(record.s3.object.sequencer, '00000000000004D200000001');
            assert.strictEqual(record.s3.object.versionId, encode(versionId));
        });

        it('should keep a null version when the object has none', () => {
            const { value } = tenantEvent.buildS3Message(buildTenantEvent());
            assert.strictEqual(JSON.parse(value.toString()).Records[0].s3.object.versionId, null);
        });
    });

    describe('readTenantEvent', () => {
        const read = value => tenantEvent.readTenantEvent(Buffer.from(JSON.stringify(value)));

        it('should give the event and its destination', () => {
            const event = buildTenantEvent();
            assert.deepStrictEqual(read(event), {
                event,
                destination: { accountId: '123456789012', name: 'destination1' },
            });
        });

        it('should accept a value that is a string', () => {
            const event = buildTenantEvent();
            const result = tenantEvent.readTenantEvent(JSON.stringify(event));
            assert.deepStrictEqual(result.event, event);
        });

        [
            ['a value that is not JSON', Buffer.from('{not json'), 'message_permanent'],
            ['a null value', Buffer.from('null'), 'message_permanent'],
            ['a value that is an array', Buffer.from('[]'), 'message_permanent'],
            ['a value that is a number', Buffer.from('5'), 'message_permanent'],
            ['a message with no destination ARN',
                Buffer.from(JSON.stringify(buildTenantEvent({ destinationArn: undefined }))), 'legacy_unstamped'],
            ['a message with a null destination ARN',
                Buffer.from(JSON.stringify(buildTenantEvent({ destinationArn: null }))), 'legacy_unstamped'],
            ['an envelope version other than 1',
                Buffer.from(JSON.stringify(buildTenantEvent({ envelopeVersion: 2 }))), 'message_permanent'],
            ['a message with no envelope version',
                Buffer.from(JSON.stringify(buildTenantEvent({ envelopeVersion: undefined }))), 'message_permanent'],
            ['a message with no bucket',
                Buffer.from(JSON.stringify(buildTenantEvent({ bucket: undefined }))), 'message_permanent'],
            ['a message with no key',
                Buffer.from(JSON.stringify(buildTenantEvent({ key: '' }))), 'message_permanent'],
            ['a message whose sequencer is not a string',
                Buffer.from(JSON.stringify(buildTenantEvent({ sequencer: 5 }))), 'message_permanent'],
            ['a message with no sequencer',
                Buffer.from(JSON.stringify(buildTenantEvent({ sequencer: undefined }))), 'message_permanent'],
            ['an ARN that does not parse',
                Buffer.from(JSON.stringify(buildTenantEvent({ destinationArn: 'arn:aws:sqs:::q' }))),
                'destination_missing'],
            ['a global ARN',
                Buffer.from(JSON.stringify(buildTenantEvent({ destinationArn: 'arn:scality:bucketnotif:::d1' }))),
                'global_unrouted'],
        ].forEach(([name, value, dropClass]) => {
            it(`should drop ${name} as ${dropClass}`, () => {
                const result = tenantEvent.readTenantEvent(value);
                assert.strictEqual(result.dropClass, dropClass);
                assert.strictEqual(result.destination, undefined);
            });
        });

        it('should keep the parsed fields of a message that it drops', () => {
            const result = read(buildTenantEvent({ envelopeVersion: 2 }));
            assert.strictEqual(result.event.bucket, 'b1');
            assert.strictEqual(result.event.destinationArn, tenantArn);
        });

        it('should name its drop classes in the constants', () => {
            assert.deepStrictEqual(Object.values(constants.dropClasses).sort(), [
                'destination_missing', 'global_unrouted', 'internal_error', 'legacy_unstamped',
                'message_permanent', 'record_fetch_denied', 'record_unavailable',
            ]);
        });
    });
});
