const assert = require('assert');
const werelogs = require('werelogs');
const sinon = require('sinon');

const NotificationConfigManager
    = require('../../../extensions/notification/NotificationConfigManager');
const NotificationQueuePopulator
    = require('../../../extensions/notification/NotificationQueuePopulator');
const mongoConfig
    = require('../../config.json').queuePopulator.mongo;
const notificationConfig
    = require('../../config.notification.json').extensions.notification;
const { listEntries } = require('../../utils/nullVersionRows');

const logger = new werelogs.Logger('NotificationConfigManager:test');

const config = {
    bucket: 'example-bucket',
    notificationConfiguration: {
        queueConfig: [
            {
                events: ['s3:ObjectCreated:Put'],
                queueArn: 'arn:scality:bucketnotif:::destination1',
                filterRules: [],
            },
            {
                events: ['s3:ObjectRemoved:Delete'],
                queueArn: 'arn:scality:bucketnotif:::destination2',
                filterRules: [],
            },
        ],
    },
};

describe('NotificationQueuePopulator ::', () => {
    let bnConfigManager;
    let notificationQueuePopulator;

    beforeEach(() => {
        bnConfigManager = new NotificationConfigManager({
            mongoConfig,
            bucketMetastore: '__metastore',
            maxCachedConfigs: 1000,
            logger,
        });
        notificationQueuePopulator = new NotificationQueuePopulator({
            config: notificationConfig,
            bnConfigManager,
            logger,
        });
        notificationQueuePopulator._metricsStore = {
            notifEvent: () => null,
        };
    });

    describe('_isBucketEntry ::', () => {
        it('should return true if entry is a bucket entry', done => {
            const isBucket =
                notificationQueuePopulator._isBucketEntry('__metastore', 'example-bucket');
            assert.strictEqual(isBucket, true);
            return done();
        });
        it('should return false if entry is an object entry', done => {
            const isBucket =
                notificationQueuePopulator._isBucketEntry('example-bucket', 'example-key');
            assert.strictEqual(isBucket, false);
            return done();
        });
    });

    describe('_processObjectEntry ::', () => {
        it('should publish object entry in notification topic of destination1', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination1');
        });

        it('should publish object entry in notification topic of destination2', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectRemoved:Delete',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
                assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination2');
        });

        it('should not publish object entry in notification topic if ' +
            'config validation failed', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectRemoved:DeleteMarkerCreated',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'versionId': '1234',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert(publishStub.notCalled);
        });

        it('should publish object entry to internal shared topic only once ' +
            'when multiple destinations are valid for that event', async () => {
            // override the destinations' config to use the default shared topic
            notificationQueuePopulator.notificationConfig = {
                ...notificationConfig,
                destinations: notificationConfig.destinations.map(destination => ({
                    ...destination,
                    internalTopic: '',
                })),
            };
            sinon.stub(bnConfigManager, 'getConfig').returns({
                bucket: 'example-bucket',
                notificationConfiguration: {
                    queueConfig: [
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination1',
                            filterRules: [],
                        },
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination2',
                            filterRules: [],
                        }
                    ],
                },
            });
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert(publishStub.calledOnce);
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'backbeat-bucket-notification');
        });

        it('should publish object entry to same custom internal topic only once ' +
            'when multiple destinations are valid for that event', async () => {
            // override the destinations' config to use a single custom internal topic
            notificationQueuePopulator.notificationConfig = {
                ...notificationConfig,
                destinations: notificationConfig.destinations.map(destination => ({
                    ...destination,
                    internalTopic: 'custom-topic',
                })),
            };
            sinon.stub(bnConfigManager, 'getConfig').returns({
                bucket: 'example-bucket',
                notificationConfiguration: {
                    queueConfig: [
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination1',
                            filterRules: [],
                        },
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination2',
                            filterRules: [],
                        }
                    ],
                },
            });
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert(publishStub.calledOnce);
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'custom-topic');
        });

        it('should publish object entry to each entry\'s destination topic when multiple ' +
            'destinations are valid for an event', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns({
                bucket: 'example-bucket',
                notificationConfiguration: {
                    queueConfig: [
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination1',
                            filterRules: [],
                        },
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination2',
                            filterRules: [],
                        },
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination3',
                            filterRules: [],
                        },
                        {
                            events: ['s3:ObjectCreated:Put'],
                            queueArn: 'arn:scality:bucketnotif:::destination4',
                            filterRules: [],
                        },
                    ],
                },
            });
            // override the destinations' config to add two new destinations that use
            // the default shared internal topic
            notificationQueuePopulator.notificationConfig = {
                ...notificationConfig,
                destinations: [
                    ...notificationConfig.destinations,
                    {
                        resource: 'destination3',
                        topic: 'destination-topic-3',
                    },
                    {
                        resource: 'destination4',
                        topic: 'destination-topic-4',
                    },
                ],
            };
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert(publishStub.calledThrice);
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination1');
            assert.strictEqual(publishStub.getCall(1).args.at(0), 'internal-notification-topic-destination2');
            assert.strictEqual(publishStub.getCall(2).args.at(0), 'backbeat-bucket-notification');
        });

        it('should not publish object entry in notification topic if ' +
            'notification is non standard', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns({
                bucket: 'example-bucket',
                notificationConfiguration: {
                    queueConfig: [
                        {
                            events: ['s3:ObjectCreated:*'],
                            queueArn: 'arn:scality:bucketnotif:::destination1',
                            filterRules: [],
                        },
                    ],
                },
            });
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:non-standard',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert(publishStub.notCalled);
        });

        it('should use proper fields or S3C delete notification', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish').returns();
            const timestamp = new Date().toISOString();
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key\x0098500086134471999999RG001  0',
                {},
                'del',
                {
                    versionId: '123456',
                    commitTimestamp: timestamp,
                }
            );
            const expectedMessage = {
                bucket: 'example-bucket',
                key: 'example-key',
                versionId: '123456',
                dateTime: timestamp,
                eventType: 's3:ObjectRemoved:Delete',
                region: null,
                schemaVersion: null,
                size: null,
            };
            assert(publishStub.calledOnce);
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination2');
            assert.strictEqual(publishStub.getCall(0).args.at(1), 'example-bucket/example-key');
            assert.deepEqual(JSON.parse(publishStub.getCall(0).args.at(2)), expectedMessage);
        });

        it('should use originOp from overheadFields for delete operation with lifecycle expiration', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns({
                bucket: 'example-bucket',
                notificationConfiguration: {
                    queueConfig: [
                        {
                            events: ['s3:ObjectRemoved:Delete', 's3:LifecycleExpiration:Delete'],
                            queueArn: 'arn:scality:bucketnotif:::destination1',
                            filterRules: [],
                        },
                    ],
                },
            });
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish').returns();
            const timestamp = new Date().toISOString();
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {},
                'del',
                {
                    versionId: '123456',
                    commitTimestamp: timestamp,
                    originOp: 's3:LifecycleExpiration:Delete',
                }
            );
            const expectedMessage = {
                bucket: 'example-bucket',
                key: 'example-key',
                versionId: '123456',
                dateTime: timestamp,
                eventType: 's3:LifecycleExpiration:Delete',
                region: null,
                schemaVersion: null,
                size: null,
            };
            assert(publishStub.calledOnce);
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination1');
            assert.strictEqual(publishStub.getCall(0).args.at(1), 'example-bucket/example-key');
            assert.deepEqual(JSON.parse(publishStub.getCall(0).args.at(2)), expectedMessage);
        });
    });

    describe('filterAsync ::', () => {
        it('should fail if entry value parse fails', done => {
            const processEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry');
            const entry = {
                bucket: 'example-bucket',
                key: 'examlpe-key',
                type: 'put',
                value: '}{',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processEntryStub.notCalled);
                return done();
            });
        });

        it('should ignore bucket operations', done => {
            const processObjectEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry');
            const processBucketEntryStub = sinon.stub(notificationQueuePopulator, '_processBucketEntry');
            const entry = {
                bucket: 'users..bucket',
                key: 'example-key',
                type: 'put',
                value: '{}',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processObjectEntryStub.notCalled);
                assert(processBucketEntryStub.notCalled);
                return done();
            });
        });

        it('should ignore internal bucket operations', done => {
            const processObjectEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry');
            const processBucketEntryStub = sinon.stub(notificationQueuePopulator, '_processBucketEntry');
            const entry = {
                bucket: 'internal..backupIndex',
                key: 'example-key',
                type: 'put',
                value: '{}',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processObjectEntryStub.notCalled);
                assert(processBucketEntryStub.notCalled);
                return done();
            });
        });

        it('should ignore mpu bucket operations', done => {
            const processObjectEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry');
            const processBucketEntryStub = sinon.stub(notificationQueuePopulator, '_processBucketEntry');
            const entry = {
                bucket: '__metastore',
                key: 'mpuShadowBucketexample-bucket',
                type: 'put',
                value: '{}',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processObjectEntryStub.notCalled);
                assert(processBucketEntryStub.notCalled);
                return done();
            });
        });

        it('should updated config when a bucket entry contains notification configuration', done => {
            const processEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry').yields();
            const setConfigStub = sinon.stub(notificationQueuePopulator.bnConfigManager, 'setConfig').returns(true);
            const entry = {
                bucket: '__metastore',
                key: 'example-bucket',
                type: 'put',
                value: '{"attributes":"{\\"name\\":\\"example-bucket\\",\\"notificationConfiguration\\":' +
                    '{\\"queueConfig\\":[{\\"events\\":[\\"s3:ObjectCreated:*\\"],\\"queueArn\\":' +
                    '\\"arn:scality:bucketnotif:::notification-target\\"}]}}"}',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processEntryStub.notCalled);
                assert(setConfigStub.calledWithMatch(
                    'example-bucket',
                    {
                        bucket: 'example-bucket',
                        notificationConfiguration: {
                            queueConfig: [
                                {
                                    events: ['s3:ObjectCreated:*'],
                                    queueArn: 'arn:scality:bucketnotif:::notification-target',
                                },
                            ],
                        },
                    },
                ));
                return done();
            });
        });

        it('remove config when bucket no longer has notification configured', done => {
            const processEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry').yields();
            const removeConfigStub = sinon.stub(notificationQueuePopulator.bnConfigManager, 'removeConfig')
                .returns(true);
            const entry = {
                bucket: '__metastore',
                key: 'example-bucket',
                type: 'put',
                value: '{"attributes":"{\\"name\\":\\"example-bucket\\"}"}',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processEntryStub.notCalled);
                assert(removeConfigStub.calledWithMatch('example-bucket'));
                return done();
            });
        });

        it('should remove config whe bucket is deleted', done => {
            const processEntryStub = sinon.stub(notificationQueuePopulator, '_processObjectEntry').yields();
            const removeConfigStub = sinon.stub(notificationQueuePopulator.bnConfigManager, 'removeConfig')
                .returns(true);
            const entry = {
                bucket: '__metastore',
                key: 'example-bucket',
                type: 'del',
                value: undefined,
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processEntryStub.notCalled);
                assert(removeConfigStub.calledWithMatch('example-bucket'));
                return done();
            });
        });

        it('should process an object entry', done => {
            const processEntryCbStub = sinon.stub(notificationQueuePopulator, '_processObjectEntryCb')
                .yields();
            const entry = {
                bucket: 'example-bucket',
                key: 'example-key',
                type: 'put',
                value: '{}',
                overheadFields: {
                    opTimestamp: new Date().toISOString(),
                },
            };
            notificationQueuePopulator.filterAsync(entry, err => {
                assert.ifError(err);
                assert(processEntryCbStub.calledOnceWith(entry.bucket, entry.key, {}));
                return done();
            });
        });
    });

    describe('_getVersionId', () => {
        [
            {
                desc: 'non versioned',
                input: {},
                overhead: null,
                out: null
            },
            {
                desc: 'versioned',
                input: { versionId: '1234' },
                overhead: null,
                out: '1234'
            },
            {
                desc: 'versioned (S3C delete case)',
                input: {},
                overhead: { versionId: '1234' },
                out: '1234'
            },
            {
                desc: 'a null version',
                input: { isNull: true, versionId: '1234' },
                overhead: null,
                out: null
            },
        ].forEach(tests => {
            const { desc, input, overhead, out } = tests;
            it(`Should return ${out} when object is ${desc}`, () => {
                const versionId = notificationQueuePopulator._getVersionId(input, overhead);
                assert.strictEqual(versionId, out);
            });
        });
    });

    describe('_shouldProcessEntry ::', () => {
        [
            {
                desc: 'version',
                key: 'version-key\x001234',
                value: {
                    versionId: '1234',
                },
                out: true,
            },
            {
                desc: 'non versioned master',
                key: 'master-key',
                value: {},
                out: true,
            },
            {
                desc: 'null versioned master',
                key: 'master-key',
                value: {
                    versionId: '1234',
                    isNull: true,
                },
                out: true,
            },
            {
                desc: 'versioned master',
                key: 'master-key',
                value: {
                    versionId: '1234',
                },
                out: false,
            },
            ...listEntries().map(({ desc, key, value, shadowed }) =>
                ({ desc, key, value, out: !shadowed })),
        ].forEach(params => {
            const { desc, key, value, out } = params;
            it(`Should return ${out} if ${desc}`, () => {
                const val = notificationQueuePopulator._shouldProcessEntry(key, value);
                assert.strictEqual(val, out);
            });
        });
    });

    describe('_processObjectEntryCb ::', () => {
        it('should properly throw an error if entry value parse fails', done => {
            notificationQueuePopulator._metricsStore = {
                notifEvent: sinon.stub().throws(new Error('Error processing entry')),
            };
            notificationQueuePopulator._processObjectEntryCb('example-bucket', 'example-key', {}, 'put', {}, err => {
                assert(err);
                assert.strictEqual(err.message, 'Error processing entry');
                return done();
            });
        });
    });

    describe('trace context propagation ::', () => {
        const tp = '00-abcdef1234567890abcdef1234567890-1234567890abcdef-01';
        const ts = 'congo=t61rcWkgMzE';

        it('should attach traceparent header when oplog value has traceContext', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                    'traceContext': { traceparent: tp, tracestate: ts },
                });
            assert(publishStub.calledOnce);
            // publish(topic, key, message, optEntriesToPublish, headers)
            const headers = publishStub.getCall(0).args.at(4);
            assert.deepStrictEqual(headers, [
                { traceparent: tp },
                { tracestate: ts },
            ]);
        });

        it('should attach traceparent-only header when tracestate is missing', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                    'traceContext': { traceparent: tp },
                });
            const headers = publishStub.getCall(0).args.at(4);
            assert.deepStrictEqual(headers, [{ traceparent: tp }]);
        });

        it('should pass undefined headers when oplog value has no traceContext', async () => {
            sinon.stub(bnConfigManager, 'getConfig').returns(config);
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            const headers = publishStub.getCall(0).args.at(4);
            assert.strictEqual(headers, undefined);
        });
    });
});


describe('NotificationQueuePopulator with multiple rules ::', () => {
    let bnConfigManager;
    let notificationQueuePopulator;

    beforeEach(() => {
        bnConfigManager = new NotificationConfigManager({
            mongoConfig,
            bucketMetastore: '__metastore',
            maxCachedConfigs: 1000,
            logger,
        });
        sinon.stub(bnConfigManager, 'getConfig').returns({
            bucket: 'example-bucket',
            notificationConfiguration: {
                queueConfig: [
                    {
                        events: ['s3:ObjectCreated:*'],
                        queueArn: 'arn:scality:bucketnotif:::destination1',
                        id: '0',
                        filterRules: [
                            {
                                name: 'Prefix',
                                value: 'toto/',
                            },
                        ],
                    }, {
                        events: ['s3:ObjectCreated:*'],
                        queueArn: 'arn:scality:bucketnotif:::destination1',
                        id: '1',
                        filterRules: [
                            {
                                name: 'Prefix',
                                value: 'tata/',
                            },
                        ],
                    },
                ],
            },
        });
        notificationQueuePopulator = new NotificationQueuePopulator({
            config: notificationConfig,
            bnConfigManager,
            logger,
        });
        notificationQueuePopulator._metricsStore = {
            notifEvent: () => null,
        };
    });

    describe('_processObjectEntry with multiple rules::', () => {
        it('should publish object entry if it matches the first rule', async () => {
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'toto/example-key',
                {
                    'key': 'toto/example-key',
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination1');
        });

        it('should publish object entry if it matches the second rule', async () => {
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'tata/example-key',
                {
                    'key': 'tata/example-key',
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            assert.strictEqual(publishStub.getCall(0).args.at(0), 'internal-notification-topic-destination1');
        });

        it('should not publish object entry if it does not match any rule', async () => {
            const publishStub = sinon.stub(notificationQueuePopulator, 'publish');
            await notificationQueuePopulator._processObjectEntry(
                'example-bucket',
                'example-key',
                {
                    'key': 'example-key',
                    'originOp': 's3:ObjectCreated:Put',
                    'dataStoreName': 'metastore',
                    'content-length': '100',
                    'last-modified': '0000',
                    'md-model-version': '1',
                });
            sinon.assert.notCalled(publishStub);
        });
    });
});

describe('NotificationQueuePopulator skipTenantRules ::', () => {
    const envNames = [
        'EXTENSIONS_NOTIFICATION_SKIP_TENANT_RULES',
        'BACKBEAT_CONFIG_OVERRIDES',
    ];
    const tenantRule = {
        id: 'tenant',
        events: ['s3:ObjectCreated:Put'],
        queueArn: 'arn:scality:bucketnotif::123456789012:destination1',
        filterRules: [],
    };
    const globalRule = {
        id: 'global',
        events: ['s3:ObjectCreated:Put'],
        queueArn: 'arn:scality:bucketnotif:::destination1',
        filterRules: [],
    };
    const entry = {
        'originOp': 's3:ObjectCreated:Put',
        'dataStoreName': 'metastore',
        'content-length': '100',
        'last-modified': '0000',
        'md-model-version': '1',
    };
    let savedEnv;
    let bnConfigManager;

    function buildPopulator(extConfig) {
        const populator = new NotificationQueuePopulator({
            config: extConfig,
            bnConfigManager,
            logger,
        });
        populator._metricsStore = {
            notifEvent: () => null,
        };
        return populator;
    }

    function stubRules(queueConfig) {
        sinon.stub(bnConfigManager, 'getConfig').returns({
            bucket: 'example-bucket',
            notificationConfiguration: { queueConfig },
        });
    }

    beforeEach(() => {
        savedEnv = {};
        envNames.forEach(name => {
            savedEnv[name] = process.env[name];
            delete process.env[name];
        });
        bnConfigManager = new NotificationConfigManager({
            mongoConfig,
            bucketMetastore: '__metastore',
            maxCachedConfigs: 1000,
            logger,
        });
    });

    afterEach(() => {
        sinon.restore();
        envNames.forEach(name => {
            if (savedEnv[name] === undefined) {
                delete process.env[name];
            } else {
                process.env[name] = savedEnv[name];
            }
        });
    });

    it('should publish for a tenant rule named like the destination when the switch is off', async () => {
        const populator = buildPopulator(notificationConfig);
        stubRules([tenantRule]);
        const publishStub = sinon.stub(populator, 'publish');
        await populator._processObjectEntry('example-bucket', 'example-key', entry);
        sinon.assert.calledOnce(publishStub);
        assert.strictEqual(publishStub.getCall(0).args[0], 'internal-notification-topic-destination1');
    });

    it('should skip a tenant rule named like the destination when the switch is on', async () => {
        const populator = buildPopulator({ ...notificationConfig, skipTenantRules: true });
        stubRules([tenantRule]);
        const publishStub = sinon.stub(populator, 'publish');
        await populator._processObjectEntry('example-bucket', 'example-key', entry);
        sinon.assert.notCalled(publishStub);
    });

    it('should match the global rule behind a skipped tenant rule of the same name', async () => {
        const populator = buildPopulator({ ...notificationConfig, skipTenantRules: true });
        stubRules([tenantRule, globalRule]);
        const publishStub = sinon.stub(populator, 'publish');
        const infoSpy = sinon.spy(logger, 'info');
        await populator._processObjectEntry('example-bucket', 'example-key', entry);
        sinon.assert.calledOnce(publishStub);
        const publishing = infoSpy.getCalls().find(call => call.args[0] === 'publishing message');
        assert(publishing);
        assert.strictEqual(publishing.args[1].matchingConfig.id, 'global');
    });
});

describe('NotificationQueuePopulator startup line ::', () => {
    const envNames = [
        'EXTENSIONS_NOTIFICATION_SKIP_TENANT_RULES',
        'BACKBEAT_CONFIG_OVERRIDES',
    ];
    let savedEnv;

    beforeEach(() => {
        savedEnv = {};
        envNames.forEach(name => {
            savedEnv[name] = process.env[name];
            delete process.env[name];
        });
    });

    afterEach(() => {
        sinon.restore();
        envNames.forEach(name => {
            if (savedEnv[name] === undefined) {
                delete process.env[name];
            } else {
                process.env[name] = savedEnv[name];
            }
        });
    });

    it('should log the switch source once when the switch is on', () => {
        const infoSpy = sinon.spy(logger, 'info');
        const bnConfigManager = new NotificationConfigManager({
            mongoConfig,
            bucketMetastore: '__metastore',
            maxCachedConfigs: 1000,
            logger,
        });
        new NotificationQueuePopulator({
            config: { ...notificationConfig, skipTenantRules: true },
            bnConfigManager,
            logger,
        });
        const lines = infoSpy.getCalls()
            .filter(call => call.args[0] === 'notification skipTenantRules switch is on');
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], { source: 'config file' });
    });
});
