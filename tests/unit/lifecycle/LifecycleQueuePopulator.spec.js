const assert = require('assert');
const sinon = require('sinon');
const werelogs = require('werelogs');
const { encode } = require('@scality/arsenal').versioning.VersionID;

const config = require('../../../lib/Config');
const {
    coldStorageRestoreAdjustTopicPrefix,
    coldStorageRestoreTopicPrefix,
    coldStorageGCTopicPrefix,
    coldStorageArchiveTopicPrefix,
} = config.extensions.lifecycle;

const LifecycleQueuePopulator = require('../../../extensions/lifecycle/LifecycleQueuePopulator');
const { errors } = require('@scality/arsenal');

const logger = new werelogs.Logger('test:LifecycleQueuePopulator');

const params = {
    authConfig: {
        transport: 'http',
    },
    logger,
};
const coldLocationConfigs = {
    'dmf-v1': {
        isCold: true,
        type: 'tlp',
    },
    'dmf-v2': {
        isCold: true,
        type: 'tlp',
    },
};
const locationConfigs = {
    'us-east-1': {
        type: 'aws_s3',
    },
    'us-east-2': {
        type: 'aws_s3',
    },
};

const templateEntry = {
    'md-model-version': 2,
    'owner-display-name': 'Bart',
    'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
    'content-length': 542,
    'content-type': 'text/plain',
    'last-modified': '2017-07-13T02:44:25.519Z',
    'content-md5': '01064f35c238bd2b785e34508c3d27f4',
    'x-amz-version-id': 'null',
    'x-amz-server-version-id': '',
    'x-amz-storage-class': 'dmf-v1',
    'x-amz-server-side-encryption': '',
    'x-amz-server-side-encryption-aws-kms-key-id': '',
    'x-amz-server-side-encryption-customer-algorithm': '',
    'x-amz-website-redirect-location': '',
    'acl': {
        Canned: 'private',
        FULL_CONTROL: [],
        WRITE_ACP: [],
        READ: [],
        READ_ACP: [],
    },
    'key': 'hosts',
    'location': [
        {
            key: '29258f299ddfd65f6108e6cd7bd2aea9fbe7e9e0',
            size: 542,
            start: 0,
            dataStoreName: 'file',
            dataStoreETag: '1:01064f35c238bd2b785e34508c3d27f4',
        },
    ],
    'isDeleteMarker': false,
    'tags': {},
    'replicationInfo': {},
    'versionId': '98500086134471999999RG001  0',
    'isNFS': true,
    'archive': {
        archiveInfo: {
            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
            archiveVersion: 7504504064263669,
        },
        restoreRequestedAt: Date.now(),
        restoreRequestedDays: 1,
    },
    'dataStoreName': 'us-east-1',
};

function getKafkaEntry(originOp) {
    const entry = templateEntry;
    entry.originOp = originOp;
    return {
        type: 'put',
        bucket: 'lc-queue-populator-test-bucket',
        key: 'hosts\x0098500086134471999999RG001  0',
        value: JSON.stringify(entry),
    };
}

describe('LifecycleQueuePopulator', () => {
    function _stubSetupProducer(topic, cb) {
        // fake producer connection
        setTimeout(() => {
            this._producers[topic] = {
                send: () => {},
            };
            return cb();
        }, 100);
    }

    describe('constructor', () => {
        it('should not create vaultClientWrapper when no auth config passed', () => {
            const params = {};
            const lcqp = new LifecycleQueuePopulator(params);
            assert.strictEqual(lcqp.vaultClientWrapper, undefined);
        });
    });

    describe('Producer', () => {
        let lcqp;
        beforeEach(() => {
            lcqp = new LifecycleQueuePopulator(params);
            sinon.stub(lcqp, '_setupProducer').callsFake(_stubSetupProducer);
        });
        afterEach(() => {
            sinon.restore();
        });
        it('should not setup producers if no cold locations are configured', done => {
            lcqp.locationConfigs = locationConfigs;
            lcqp.setupProducers(() => {
                const producers = Object.keys(lcqp._producers);
                assert.strictEqual(producers.length, 0);
                done();
            });
        });
        it('should have four producers per cold location', done => {
            lcqp.locationConfigs = Object.assign({}, locationConfigs, coldLocationConfigs);
            lcqp.setupProducers(() => {
                const producers = Object.keys(lcqp._producers);
                const coldLocations = Object.keys(coldLocationConfigs);
                assert.strictEqual(producers.length, coldLocations.length * 4);
                coldLocations.forEach(loc => {
                    assert(producers.includes(`${coldStorageRestoreAdjustTopicPrefix}${loc}`));
                    assert(producers.includes(`${coldStorageRestoreTopicPrefix}${loc}`));
                    assert(producers.includes(`${coldStorageGCTopicPrefix}${loc}`));
                    assert(producers.includes(`${coldStorageArchiveTopicPrefix}${loc}`));
                });
                done();
            });
        });
    });

    describe(':_handleRestoreOp', () => {
        let lcqp;
        const handleRestoreOp = entry => lcqp._handleRestoreOp(entry, JSON.parse(entry.value));
        const getAccountIdStub = sinon
            .stub()
            .yields(null, '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be');
        beforeEach(() => {
            lcqp = new LifecycleQueuePopulator(params);
            lcqp.locationConfigs = Object.assign({}, coldLocationConfigs, locationConfigs);
            lcqp.vaultClientWrapper = {
                getAccountId: getAccountIdStub,
            };
        });
        afterEach(() => {
            sinon.restore();
        });
        describe('restore requests', () => {
            const kafkaSendStub = sinon.stub().yields();
            const kafkaAdjustSendStub = sinon.stub().yields();
            let clock;

            beforeEach(() => {
                clock = sinon.useFakeTimers({
                    now: 1499913865515,
                });
                lcqp._producers[`${coldStorageRestoreAdjustTopicPrefix}dmf-v1`] = {
                    send: kafkaAdjustSendStub,
                };
                lcqp._producers[`${coldStorageRestoreTopicPrefix}dmf-v1`] = {
                    send: kafkaSendStub,
                };
            });

            afterEach(() => {
                kafkaSendStub.reset();
                kafkaAdjustSendStub.reset();
                clock.restore();
            });

            [
                {
                    requestDays: 3,
                    timeProgressionFactor: 1,
                    sentDurationSecs: 259200,
                },
                {
                    requestDays: 3,
                    timeProgressionFactor: 17281, // 3 days in 15 seconds
                    sentDurationSecs: 15,
                },
            ].forEach(params => {
                const p = params.timeProgressionFactor;
                it(`should send restore duration in initial restore request, with time factor ${p}`, () => {
                    config.timeOptions.timeProgressionFactor = params.timeProgressionFactor;

                    const objMd = {
                        'md-model-version': 2,
                        'owner-display-name': 'Bart',
                        'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
                        'x-amz-storage-class': 'dmf-v1',
                        'content-length': 542,
                        'content-type': 'text/plain',
                        'last-modified': '2017-07-13T02:44:25.515Z',
                        'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                        'key': 'object',
                        'location': [],
                        'isDeleteMarker': false,
                        'isNull': false,
                        'archive': {
                            archiveInfo: {
                                archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                                archiveVersion: 7504504064263669,
                            },
                            restoreRequestedAt: '2017-07-11T02:44:25.515Z',
                            restoreRequestedDays: params.requestDays,
                        },
                        'dataStoreName': 'dmf-v1',
                        'originOp': 's3:ObjectRestore:Post',
                    };
                    const entry = {
                        type: 'put',
                        bucket: 'lc-queue-populator-test-bucket',
                        key: 'object',
                        value: JSON.stringify(objMd),
                    };

                    handleRestoreOp(entry);

                    assert(!kafkaAdjustSendStub.calledOnce);
                    assert(kafkaSendStub.calledOnce);

                    const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
                    const expectedMessage = {
                        accountId: '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
                        bucketName: 'lc-queue-populator-test-bucket',
                        objectKey: 'object',
                        eTag: '01064f35c238bd2b785e34508c3d27f4',
                        archiveInfo: {
                            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                            archiveVersion: 7504504064263669,
                        },
                        requestedDurationSecs: params.sentDurationSecs,
                        requestId: message.requestId,
                        transitionTime: '2017-07-11T02:44:25.515Z',
                    };
                    assert.deepStrictEqual(message, expectedMessage);
                });
            });

            it('should send duration-adjust message for already restored objects', () => {
                const objMd = {
                    'md-model-version': 2,
                    'owner-display-name': 'Bart',
                    'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
                    'x-amz-storage-class': 'dmf-v1',
                    'content-length': 542,
                    'content-type': 'text/plain',
                    'last-modified': '2017-07-13T02:44:25.515Z',
                    'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                    'key': 'object',
                    'location': [],
                    'isDeleteMarker': false,
                    'isNull': false,
                    'archive': {
                        archiveInfo: {
                            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                            archiveVersion: 7504504064263669,
                        },
                        restoreCompletedAt: '2017-07-13T02:44:25.519Z',
                        restoreWillExpireAt: '2017-07-15T02:44:25.519Z',
                    },
                    'dataStoreName': 'dmf-v1',
                    'originOp': 's3:ObjectRestore:Post',
                };
                const entry = {
                    type: 'put',
                    bucket: 'lc-queue-populator-test-bucket',
                    key: 'object',
                    value: JSON.stringify(objMd),
                };

                handleRestoreOp(entry);

                assert(kafkaAdjustSendStub.calledOnce);
                assert(!kafkaSendStub.calledOnce);

                const message = JSON.parse(kafkaAdjustSendStub.args[0][0][0].message);
                const expectedMessage = {
                    adjust: {
                        restoreWillExpireAt: '2017-07-15T02:44:25.519Z',
                    },
                    archiveInfo: {
                        archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                        archiveVersion: 7504504064263669,
                    },
                    requestId: message.requestId,
                    updatedAt: '2017-07-13T02:44:25.515Z',
                };
                assert.deepStrictEqual(message, expectedMessage);
            });

            [
                { it: 'a string', restoreWillExpireAt: '2017-07-12T02:44:25.519Z' },
                { it: 'an extended JSON date', restoreWillExpireAt: { $date: Date.parse('2017-07-12T02:44:25.519Z') } },
            ].forEach(params => {
                it(`should not send duration-adjust for already expired restored objects (${params.it})`, () => {
                    const objMd = {
                        'md-model-version': 2,
                        'owner-display-name': 'Bart',
                        'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
                        'x-amz-storage-class': 'dmf-v1',
                        'content-length': 542,
                        'content-type': 'text/plain',
                        'last-modified': '2017-07-13T02:44:25.515Z',
                        'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                        'key': 'object',
                        'location': [],
                        'isDeleteMarker': false,
                        'isNull': false,
                        'archive': {
                            archiveInfo: {
                                archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                                archiveVersion: 7504504064263669,
                            },
                            restoreCompletedAt: '2017-07-13T02:44:25.519Z',
                            restoreWillExpireAt: params.restoreWillExpireAt,
                        },
                        'dataStoreName': 'dmf-v1',
                        'originOp': 's3:ObjectRestore:Post',
                    };
                    const entry = {
                        type: 'put',
                        bucket: 'lc-queue-populator-test-bucket',
                        key: 'object',
                        value: JSON.stringify(objMd),
                    };

                    handleRestoreOp(entry);

                    assert(!kafkaAdjustSendStub.calledOnce);
                    assert(!kafkaSendStub.calledOnce);
                });
            });

            it('should skip send duration-adjust for the master entry of a versioned object', () => {
                const versionId = '98500086134471999999RG001  0';
                const objMd = {
                    'md-model-version': 2,
                    'owner-display-name': 'Bart',
                    'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
                    'x-amz-storage-class': 'dmf-v1',
                    'content-length': 542,
                    'content-type': 'text/plain',
                    'last-modified': '2017-07-13T02:44:25.515Z',
                    'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                    'key': 'object',
                    'location': [],
                    'isDeleteMarker': false,
                    'isNull': false,
                    versionId,
                    'archive': {
                        archiveInfo: {
                            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                            archiveVersion: 7504504064263669,
                        },
                        restoreCompletedAt: '2017-07-13T02:44:25.519Z',
                        restoreWillExpireAt: '2017-07-15T02:44:25.519Z',
                    },
                    'dataStoreName': 'dmf-v1',
                    'originOp': 's3:ObjectRestore:Post',
                };
                // the version entry carries the same update, and is processed on its own
                const entry = {
                    type: 'put',
                    bucket: 'lc-queue-populator-test-bucket',
                    key: 'object',
                    value: JSON.stringify(objMd),
                };

                handleRestoreOp(entry);

                assert(!kafkaAdjustSendStub.called);
                assert(!kafkaSendStub.called);

                handleRestoreOp(Object.assign({}, entry, { key: `object\x00${versionId}` }));

                assert(kafkaAdjustSendStub.calledOnce);
                assert(!kafkaSendStub.called);
            });

            describe('null version', () => {
                const versionId = '98500086134471999999RG001  0';
                const getRestoreEntry = (key, overrides) => ({
                    type: 'put',
                    bucket: 'lc-queue-populator-test-bucket',
                    key,
                    value: JSON.stringify({
                        'md-model-version': 2,
                        'owner-display-name': 'Bart',
                        'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
                        'x-amz-storage-class': 'dmf-v1',
                        'content-length': 542,
                        'content-type': 'text/plain',
                        'last-modified': '2017-07-13T02:44:25.515Z',
                        'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                        'key': 'object',
                        'location': [],
                        'isDeleteMarker': false,
                        'isNull': true,
                        versionId,
                        'archive': {
                            archiveInfo: {
                                archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                                archiveVersion: 7504504064263669,
                            },
                            restoreRequestedAt: '2017-07-11T02:44:25.515Z',
                            restoreRequestedDays: 3,
                        },
                        'dataStoreName': 'dmf-v1',
                        'originOp': 's3:ObjectRestore:Post',
                        ...overrides,
                    }),
                });

                [
                    {
                        desc: 'no version for a non-versioned object',
                        key: 'object',
                        overrides: { isNull: false, versionId: undefined },
                        expected: undefined,
                    },
                    {
                        desc: 'the encoded version id for a version',
                        key: `object\x00${versionId}`,
                        overrides: { isNull: false },
                        expected: encode(versionId),
                    },
                    {
                        desc: "'null' for the master entry of a null version",
                        key: 'object',
                        overrides: {},
                        expected: 'null',
                    },
                ].forEach(({ desc, key, overrides, expected }) => {
                    it(`should send restore request with ${desc}`, () => {
                        handleRestoreOp(getRestoreEntry(key, overrides));

                        assert(kafkaSendStub.calledOnce);
                        assert(!kafkaAdjustSendStub.called);
                        const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
                        assert.strictEqual(message.objectKey, 'object');
                        assert.strictEqual(message.objectVersion, expected);
                    });
                });

                it('should send duration-adjust for the master entry', () => {
                    const archive = {
                        archiveInfo: {
                            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                            archiveVersion: 7504504064263669,
                        },
                        restoreCompletedAt: '2017-07-13T02:44:25.519Z',
                        restoreWillExpireAt: '2017-07-15T02:44:25.519Z',
                    };

                    handleRestoreOp(getRestoreEntry('object', { archive }));
                    assert(kafkaAdjustSendStub.calledOnce);
                    assert(!kafkaSendStub.called);
                });
            });
        });

        describe('deferred restore requests', () => {
            const accountId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be';
            const versionId = '98500086134471999999RG001  0';
            const archiveInfo = {
                archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                archiveVersion: 7504504064263669,
            };

            let kafkaSendStub;
            let kafkaAdjustSendStub;
            let hotKafkaSendStub;
            let logErrorStub;
            let clock;

            // restore requested during the archive window: no archiveInfo, data still hot
            function getDeferredRestoreEntry(archiveOverrides, overrides) {
                const value = Object.assign(
                    {
                        'md-model-version': 2,
                        'owner-display-name': 'Bart',
                        'owner-id': accountId,
                        'content-length': 542,
                        'content-type': 'text/plain',
                        'last-modified': '2017-07-13T02:44:25.519Z',
                        'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                        'x-amz-storage-class': 'dmf-v1',
                        'key': 'hosts',
                        'location': [],
                        'isDeleteMarker': false,
                        'isNull': false,
                        versionId,
                        'archive':
                            archiveOverrides === undefined
                                ? {
                                      restoreRequestedAt: '2017-07-11T02:44:25.515Z',
                                      restoreRequestedDays: 3,
                                  }
                                : archiveOverrides,
                        'dataStoreName': 'us-east-1',
                        'originOp': 's3:ObjectRestore:Post',
                    },
                    overrides,
                );
                Object.keys(value).forEach(k => {
                    if (value[k] === undefined) {
                        delete value[k];
                    }
                });
                return {
                    type: 'put',
                    bucket: 'lc-queue-populator-test-bucket',
                    key: `hosts\x00${versionId}`,
                    value: JSON.stringify(value),
                };
            }

            // same object, once archived: archiveInfo set and data moved to the cold location
            function getCompletedArchiveEntry(archiveOverrides) {
                return getDeferredRestoreEntry(
                    Object.assign(
                        {
                            archiveInfo,
                            restoreRequestedAt: '2017-07-11T02:44:25.515Z',
                            restoreRequestedDays: 3,
                        },
                        archiveOverrides,
                    ),
                    {
                        dataStoreName: 'dmf-v1',
                        originOp: 's3:LifecycleTransition:Direct',
                    },
                );
            }

            beforeEach(() => {
                config.timeOptions.timeProgressionFactor = 1;
                clock = sinon.useFakeTimers({ now: 1499913865515 });
                getAccountIdStub.resetHistory();
                kafkaSendStub = sinon.stub().yields();
                kafkaAdjustSendStub = sinon.stub().yields();
                hotKafkaSendStub = sinon.stub().yields();
                lcqp._producers[`${coldStorageRestoreTopicPrefix}dmf-v1`] = {
                    send: kafkaSendStub,
                };
                lcqp._producers[`${coldStorageRestoreAdjustTopicPrefix}dmf-v1`] = {
                    send: kafkaAdjustSendStub,
                };
                // must never be used: no restore may be published to a hot location
                lcqp._producers[`${coldStorageRestoreTopicPrefix}us-east-1`] = {
                    send: hotKafkaSendStub,
                };
                logErrorStub = sinon.stub(lcqp.log, 'error').returns();
            });

            afterEach(() => {
                clock.restore();
            });

            it('should skip a restore requested before the object is archived', () => {
                handleRestoreOp(getDeferredRestoreEntry());

                assert(!kafkaSendStub.called);
                assert(!kafkaAdjustSendStub.called);
                assert(!hotKafkaSendStub.called);
                assert(!getAccountIdStub.called);
                assert(!logErrorStub.called);
            });

            it('should skip an object which was never archived nor restored', () => {
                handleRestoreOp(getDeferredRestoreEntry(undefined, { archive: undefined }));

                assert(!kafkaSendStub.called);
                assert(!hotKafkaSendStub.called);
                assert(!logErrorStub.called);
            });

            it('should initiate the pending restore on archive completion', () => {
                handleRestoreOp(getCompletedArchiveEntry());

                assert(!kafkaAdjustSendStub.called);
                assert(!hotKafkaSendStub.called);
                assert(kafkaSendStub.calledOnce);

                const kafkaEntry = kafkaSendStub.args[0][0][0];
                assert.strictEqual(
                    kafkaEntry.key,
                    encodeURIComponent(`lc-queue-populator-test-bucket/hosts\x00${versionId}`),
                );

                const message = JSON.parse(kafkaEntry.message);
                assert.deepStrictEqual(message, {
                    accountId,
                    bucketName: 'lc-queue-populator-test-bucket',
                    objectKey: 'hosts',
                    objectVersion: encode(versionId),
                    archiveInfo,
                    eTag: '01064f35c238bd2b785e34508c3d27f4',
                    requestedDurationSecs: 3 * 24 * 3600,
                    requestId: message.requestId,
                    transitionTime: '2017-07-11T02:44:25.515Z',
                });
                assert(message.requestId);
            });

            it('should not publish on archive completion without a pending restore', () => {
                handleRestoreOp(
                    getCompletedArchiveEntry({
                        restoreRequestedAt: undefined,
                        restoreRequestedDays: undefined,
                    }),
                );

                assert(!kafkaSendStub.called);
                assert(!kafkaAdjustSendStub.called);
                assert(!hotKafkaSendStub.called);
            });

            it('should adjust the expiry when the object is already restored', () => {
                handleRestoreOp(
                    getCompletedArchiveEntry({
                        restoreCompletedAt: '2017-07-13T02:44:25.519Z',
                        restoreWillExpireAt: '2017-07-15T02:44:25.519Z',
                    }),
                );

                assert(kafkaAdjustSendStub.calledOnce);
                assert(!kafkaSendStub.called);
            });
        });
    });

    describe(':_handleTransitionOp', () => {
        const accountId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be';
        const versionId = '98500086134471999999RG001  0';
        const archiveTopic = `${coldStorageArchiveTopicPrefix}dmf-v1`;

        let lcqp;
        let getAccountIdStub;
        let kafkaSendStub;

        const handleTransitionOp = entry => lcqp._handleTransitionOp(entry, JSON.parse(entry.value));

        function getTransitionEntry(overrides) {
            const value = Object.assign(
                {
                    'md-model-version': 2,
                    'owner-display-name': 'Bart',
                    'owner-id': accountId,
                    'content-length': 542,
                    'content-type': 'text/plain',
                    'last-modified': '2017-07-13T02:44:25.519Z',
                    'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                    'x-amz-storage-class': 'dmf-v1',
                    'x-amz-scal-transition-in-progress': true,
                    'x-amz-scal-transition-time': '2017-07-13T02:44:20.000Z',
                    'key': 'hosts',
                    'location': [],
                    'isDeleteMarker': false,
                    'isNull': false,
                    versionId,
                    'dataStoreName': 'us-east-1',
                    'originOp': 's3:ObjectCreated:Put',
                },
                overrides,
            );
            // allow overrides to remove a field by passing `undefined`
            Object.keys(value).forEach(k => {
                if (value[k] === undefined) {
                    delete value[k];
                }
            });
            return {
                type: 'put',
                bucket: 'lc-queue-populator-test-bucket',
                key: `hosts\x00${versionId}`,
                value: JSON.stringify(value),
            };
        }

        beforeEach(() => {
            lcqp = new LifecycleQueuePopulator(params);
            lcqp.locationConfigs = Object.assign({}, coldLocationConfigs, locationConfigs);
            getAccountIdStub = sinon.stub().yields(null, accountId);
            lcqp.vaultClientWrapper = {
                getAccountId: getAccountIdStub,
            };
            kafkaSendStub = sinon.stub().yields();
            lcqp._producers[archiveTopic] = {
                send: kafkaSendStub,
            };
        });

        afterEach(() => {
            sinon.restore();
        });

        it('should publish an archive request matching the bucket processor message', () => {
            handleTransitionOp(getTransitionEntry());

            assert(kafkaSendStub.calledOnce);
            const kafkaEntry = kafkaSendStub.args[0][0][0];
            assert.strictEqual(kafkaEntry.key, 'lc-queue-populator-test-bucket/hosts');

            const message = JSON.parse(kafkaEntry.message);
            assert.deepStrictEqual(message, {
                accountId,
                bucketName: 'lc-queue-populator-test-bucket',
                objectKey: 'hosts',
                objectVersion: encode(versionId),
                requestId: message.requestId,
                size: 542,
                eTag: '"01064f35c238bd2b785e34508c3d27f4"',
                transitionTime: '2017-07-13T02:44:20.000Z',
            });
            assert(message.requestId);
        });

        it('should fall back on last-modified when no transition time is set', () => {
            handleTransitionOp(
                getTransitionEntry({
                    'x-amz-scal-transition-time': undefined,
                }),
            );

            assert(kafkaSendStub.calledOnce);
            const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
            assert.strictEqual(message.transitionTime, '2017-07-13T02:44:25.519Z');
        });

        it('should publish the transition attempt count', () => {
            handleTransitionOp(
                getTransitionEntry({
                    'originOp': 's3:LifecycleTransition:Retry',
                    'x-amz-meta-scal-s3-transition-attempt': '3',
                }),
            );

            assert(kafkaSendStub.calledOnce);
            const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
            assert.strictEqual(message.try, 3);
        });

        it('should not set objectVersion for a non-versioned object', () => {
            const entry = getTransitionEntry({ versionId: undefined });
            entry.key = 'hosts';
            handleTransitionOp(entry);

            assert(kafkaSendStub.calledOnce);
            const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
            assert.strictEqual(message.objectVersion, undefined);
        });

        [
            {
                desc: 'transition is not in progress',
                overrides: { 'x-amz-scal-transition-in-progress': undefined },
            },
            {
                desc: 'the storage class is not cold',
                overrides: { 'x-amz-storage-class': 'us-east-2' },
            },
            {
                desc: 'the object has no storage class',
                overrides: { 'x-amz-storage-class': undefined },
            },
            {
                desc: 'the data is already in the cold location',
                overrides: { dataStoreName: 'dmf-v1' },
            },
            {
                desc: 'the object is already archived',
                overrides: {
                    archive: {
                        archiveInfo: {
                            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                            archiveVersion: 7504504064263669,
                        },
                    },
                },
            },
        ].forEach(({ desc, overrides }) => {
            it(`should not publish when ${desc}`, () => {
                handleTransitionOp(getTransitionEntry(overrides));
                assert(!getAccountIdStub.called);
                assert(!kafkaSendStub.called);
            });
        });

        it('should not re-trigger a transition on the direct-to-cold completion write', () => {
            handleTransitionOp(
                getTransitionEntry({
                    'originOp': 's3:LifecycleTransition:Direct',
                    'x-amz-scal-transition-in-progress': undefined,
                    'dataStoreName': 'dmf-v1',
                    'archive': {
                        archiveInfo: {
                            archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                            archiveVersion: 7504504064263669,
                        },
                    },
                }),
            );

            assert(!getAccountIdStub.called);
            assert(!kafkaSendStub.called);
        });

        it('should skip the master key of a versioned object', () => {
            const entry = getTransitionEntry();
            entry.key = 'hosts';
            handleTransitionOp(entry);
            assert(!kafkaSendStub.called);
        });

        it('should publish for the master key of a null version', () => {
            // a PUT to a versioning-suspended bucket writes the master key only
            const entry = getTransitionEntry({ isNull: true });
            entry.key = 'hosts';
            handleTransitionOp(entry);

            assert(kafkaSendStub.calledOnce);
            const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
            assert.strictEqual(message.objectKey, 'hosts');
            // the internal version id has no version key to be read from
            assert.strictEqual(message.objectVersion, 'null');
        });

        it('should skip delete markers', () => {
            handleTransitionOp(getTransitionEntry({ isDeleteMarker: true }));
            assert(!kafkaSendStub.called);
        });

        it('should skip mpu shadow bucket entries', () => {
            const entry = getTransitionEntry();
            entry.key = `mpuShadowBucket${entry.key}`;
            handleTransitionOp(entry);
            assert(!kafkaSendStub.called);
        });

        it('should do nothing without a vault client', () => {
            lcqp.vaultClientWrapper = null;
            handleTransitionOp(getTransitionEntry());
            assert(!kafkaSendStub.called);
        });

        it('should not publish when the account cannot be resolved', () => {
            getAccountIdStub.yields(errors.InternalError);
            handleTransitionOp(getTransitionEntry());
            assert(!kafkaSendStub.called);
        });

        it('should not throw when no producer is available', () => {
            delete lcqp._producers[archiveTopic];
            handleTransitionOp(getTransitionEntry());
            assert(getAccountIdStub.calledOnce);
        });
    });

    describe(':filter', () => {
        const bucketMD = {
            name: 'lc-queue-populator-test-bucket',
            owner: '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
            ownerDisplayName: 'Bart',
            creationDate: '2017-07-13T02:44:25.519Z',
            mdBucketModelVersion: 10,
        };

        let lcqp;
        beforeEach(() => {
            lcqp = new LifecycleQueuePopulator({
                ...params,
                config: config.extensions.lifecycle,
            });
            lcqp.locationConfigs = Object.assign({}, coldLocationConfigs, locationConfigs);
        });

        afterEach(() => {
            sinon.restore();
        });

        it('should call _handleDeleteOp on delete message', () => {
            const handleDeleteStub = sinon.stub(lcqp, '_handleDeleteOp').returns();
            lcqp.filter({
                type: 'delete',
                bucket: 'lc-queue-populator-test-bucket',
                key: 'hosts\x0098500086134471999999RG001  0',
                value: JSON.stringify(templateEntry),
            });
            assert(handleDeleteStub.calledOnce);
        });

        [
            { originOp: 's3:ObjectRestore', handler: '_handleRestoreOp' },
            { originOp: 's3:ObjectRestore:Post', handler: '_handleRestoreOp' },
            { originOp: 's3:ObjectRestore:Retry', handler: '_handleRestoreOp' },
            { originOp: 's3:ObjectCreated:Post', handler: '_handleTransitionOp' },
            { originOp: 's3:ObjectCreated:Put', handler: '_handleTransitionOp' },
            { originOp: 's3:ObjectCreated:CompleteMultipartUpload', handler: '_handleTransitionOp' },
            { originOp: 's3:ObjectCreated:Copy', handler: '_handleTransitionOp' },
            { originOp: 's3:LifecycleTransition:Retry', handler: '_handleTransitionOp' },
            { originOp: 's3:LifecycleTransition:Start', handler: null },
            { originOp: 's3:LifecycleTransition:SetArchive', handler: null },
            { originOp: 's3:LifecycleTransition:Direct', handler: '_handleRestoreOp' },
            { originOp: 's3:LifecycleTransition', handler: null },
        ].forEach(({ originOp, handler }) => {
            it(`should dispatch ${originOp} to ${handler || 'no handler'}`, () => {
                const restoreStub = sinon.stub(lcqp, '_handleRestoreOp').returns();
                const transitionStub = sinon.stub(lcqp, '_handleTransitionOp').returns();

                lcqp.filter(getKafkaEntry(originOp));

                assert.strictEqual(restoreStub.calledOnce, handler === '_handleRestoreOp');
                assert.strictEqual(transitionStub.calledOnce, handler === '_handleTransitionOp');
            });
        });

        describe('repair of a stuck direct-to-cold transition', () => {
            const versionId = '98500086134471999999RG001  0';
            const archiveInfo = {
                archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                archiveVersion: 7504504064263669,
            };

            let archiveSendStub;
            let restoreSendStub;

            function getEntry(value) {
                return {
                    type: 'put',
                    bucket: 'lc-queue-populator-test-bucket',
                    key: `hosts\x00${versionId}`,
                    value: JSON.stringify({
                        'owner-id': templateEntry['owner-id'],
                        'content-length': 542,
                        'content-md5': '01064f35c238bd2b785e34508c3d27f4',
                        'last-modified': '2017-07-13T02:44:25.519Z',
                        'x-amz-storage-class': 'dmf-v1',
                        'key': 'hosts',
                        versionId,
                        ...value,
                    }),
                };
            }

            beforeEach(() => {
                lcqp.vaultClientWrapper = {
                    getAccountId: sinon.stub().yields(null, templateEntry['owner-id']),
                };
                archiveSendStub = sinon.stub().yields();
                restoreSendStub = sinon.stub().yields();
                lcqp._producers[`${coldStorageArchiveTopicPrefix}dmf-v1`] = { send: archiveSendStub };
                lcqp._producers[`${coldStorageRestoreTopicPrefix}dmf-v1`] = { send: restoreSendStub };
            });

            it('should republish the archive request on a retry write', () => {
                lcqp.filter(
                    getEntry({
                        'originOp': 's3:LifecycleTransition:Retry',
                        'x-amz-scal-transition-in-progress': true,
                        'x-amz-meta-scal-s3-transition-attempt': '2',
                        'dataStoreName': 'us-east-1',
                        // restore requested while the transition was stuck
                        'archive': {
                            restoreRequestedAt: '2017-07-14T02:44:25.519Z',
                            restoreRequestedDays: 2,
                        },
                    }),
                );

                assert(archiveSendStub.calledOnce);
                assert(!restoreSendStub.called);
                const message = JSON.parse(archiveSendStub.args[0][0][0].message);
                assert.strictEqual(message.objectKey, 'hosts');
                assert.strictEqual(message.try, 2);
            });

            it('should not republish the archive request once archived', () => {
                lcqp.filter(
                    getEntry({
                        'originOp': 's3:LifecycleTransition:Retry',
                        'x-amz-scal-transition-in-progress': true,
                        'dataStoreName': 'us-east-1',
                        'archive': { archiveInfo },
                    }),
                );

                assert(!archiveSendStub.called);
                assert(!restoreSendStub.called);
            });

            it('should initiate the deferred restore on completion of the repaired transition', () => {
                lcqp.filter(
                    getEntry({
                        originOp: 's3:LifecycleTransition:Direct',
                        dataStoreName: 'dmf-v1',
                        archive: {
                            archiveInfo,
                            restoreRequestedAt: '2017-07-14T02:44:25.519Z',
                            restoreRequestedDays: 2,
                        },
                    }),
                );

                assert(!archiveSendStub.called);
                assert(restoreSendStub.calledOnce);
                const message = JSON.parse(restoreSendStub.args[0][0][0].message);
                assert.deepStrictEqual(message.archiveInfo, archiveInfo);
                assert.strictEqual(message.requestedDurationSecs, 2 * 24 * 3600);
            });
        });

        ['null', '42', '"str"'].forEach(value => {
            it(`should ignore a put entry whose value parses to ${value}`, () => {
                lcqp.extConfig.conductor.bucketSource = 'zookeeper';
                const restoreStub = sinon.stub(lcqp, '_handleRestoreOp').returns();
                const transitionStub = sinon.stub(lcqp, '_handleTransitionOp').returns();
                const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');

                lcqp.filter({
                    type: 'put',
                    bucket: 'lc-queue-populator-test-bucket',
                    key: 'hosts\x0098500086134471999999RG001  0',
                    value,
                });

                assert(!restoreStub.called);
                assert(!transitionStub.called);
                assert(!updateZkStub.called);
            });
        });

        it('should not update zookeeper when bucketSource is mongodb (default)', () => {
            lcqp.extConfig.conductor.bucketSource = 'mongodb';
            const putEntry = {
                type: 'put',
                bucket: 'lc-queue-populator-test-bucket',
                key: 'attributes',
                value: JSON.stringify(bucketMD),
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(!updateZkStub.called);
        });

        it('should not call _updateZkBucketNode for non-bucket entries', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: 'filemd',
                key: 'some/object/key',
                value: JSON.stringify(templateEntry),
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(!updateZkStub.called);
        });

        it('should call _updateZkBucketNode for filemd bucket entry', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: '__metastore',
                key: 'lc-queue-populator-test-bucket',
                value: JSON.stringify(bucketMD),
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(updateZkStub.calledOnce);
            assert(updateZkStub.calledWithMatch(bucketMD));
        });

        it('should not call _updateZkBucketNode for filemd shadow bucket entry', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: '__metastore',
                key: 'mpuShadowBucket-lc-queue-populator-test-bucket',
                value: JSON.stringify(bucketMD),
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(!updateZkStub.called);
        });

        it('should handle error parsing filemd bucket entry', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: '__metastore',
                key: 'lc-queue-populator-test-bucket',
                value: 'foo{}',
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(!updateZkStub.calledOnce);
        });

        it('should call _updateZkBucketNode for bucketd bucket entry', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: 'lc-queue-populator-test-bucket',
                value: JSON.stringify({
                    attributes: JSON.stringify(bucketMD),
                }),
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(updateZkStub.calledOnce);
            assert(updateZkStub.calledWithMatch(bucketMD));
        });

        it('should handle error parsing bucketd bucket entry', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: 'lc-queue-populator-test-bucket',
                value: 'foo{}',
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(!updateZkStub.calledOnce);
        });

        it('should handle bucketd bucket entry without attributes', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';
            const putEntry = {
                type: 'put',
                bucket: 'lc-queue-populator-test-bucket',
                value: JSON.stringify({}),
            };

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode');
            lcqp.filter(putEntry);
            assert(!updateZkStub.calledOnce);
        });

        it('should not call _updateZkBucketNode for delete operations', () => {
            lcqp.extConfig.conductor.bucketSource = 'zookeeper';

            const updateZkStub = sinon.stub(lcqp, '_updateZkBucketNode').yields();
            const deleteEntry = {
                type: 'delete',
                bucket: '__metastore',
                key: 'lc-queue-populator-test-bucket',
            };
            lcqp.filter(deleteEntry);
            assert(!updateZkStub.called);
        });
    });

    describe(':_handleDeleteOp', () => {
        const kafkaSendStub = sinon.stub().yields();
        const objMd = {
            'md-model-version': 2,
            'owner-display-name': 'Bart',
            'owner-id': '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be',
            'x-amz-storage-class': 'dmf-v1',
            'content-length': 542,
            'content-type': 'text/plain',
            'last-modified': '2017-07-13T02:44:25.519Z',
            'content-md5': '01064f35c238bd2b785e34508c3d27f4',
            'key': 'object',
            'location': [],
            'isDeleteMarker': false,
            'isNull': false,
            'archive': {
                archiveInfo: {
                    archiveId: '04425717-a65c-4e8a-95e1-fa1d902d9d9f',
                    archiveVersion: 7504504064263669,
                },
            },
            'dataStoreName': 'dmf-v1',
        };
        let lcqp;
        beforeEach(() => {
            lcqp = new LifecycleQueuePopulator(params);
            lcqp.locationConfigs = Object.assign({}, coldLocationConfigs, locationConfigs);
            lcqp._producers[`${coldStorageGCTopicPrefix}us-east-1`] = {
                send: kafkaSendStub,
            };
            lcqp._producers[`${coldStorageGCTopicPrefix}dmf-v1`] = {
                send: kafkaSendStub,
            };
        });
        afterEach(() => {
            kafkaSendStub.reset();
        });
        [
            {
                it: 'should skip non dmf archived/restored objects',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    'x-amz-storage-class': 'STANDARD',
                    'dataStoreName': 'us-east-1',
                },
                getAccountIdResponse: [null, '1234'],
                called: false,
            },
            {
                it: 'should skip versioned masters',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    versionId: '98500086134471999999RG001  0',
                },
                getAccountIdResponse: [null, '1234'],
                called: false,
            },
            {
                it: 'should process null versioned version',
                type: 'delete',
                key: 'object\x0098500086134471999999RG001  0',
                md: {
                    ...objMd,
                    versionId: '98500086134471999999RG001  0',
                    isNull: true,
                },
                getAccountIdResponse: [null, '1234'],
                called: true,
                objectVersion: 'null',
            },
            {
                it: 'should skip delete marker',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    isDeleteMarker: true,
                },
                getAccountIdResponse: [null, '1234'],
                called: false,
            },
            {
                it: 'should skip if location config is not found',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    'x-amz-storage-class': 'azure-archive',
                    'dataStoreName': 'azure-archive',
                },
                getAccountIdResponse: [null, '1234'],
                called: false,
            },
            {
                it: 'should skip objects still awaiting their first archive',
                type: 'delete',
                key: 'object\x0098500086134471999999RG001  0',
                md: {
                    ...objMd,
                    versionId: '98500086134471999999RG001  0',
                    archive: {
                        restoreRequestedAt: '2017-07-11T02:44:25.515Z',
                        restoreRequestedDays: 3,
                    },
                    dataStoreName: 'us-east-1',
                },
                getAccountIdResponse: [null, '1234'],
                called: false,
            },
            {
                it: 'should process version',
                type: 'delete',
                key: 'object\x0098500086134471999999RG001  0',
                md: {
                    ...objMd,
                    versionId: '98500086134471999999RG001  0',
                },
                getAccountIdResponse: [null, '1234'],
                called: true,
                objectVersion: encode('98500086134471999999RG001  0'),
            },
            {
                it: 'should process non versioned master',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                },
                getAccountIdResponse: [null, '1234'],
                called: true,
                objectVersion: undefined,
            },
            {
                it: 'should process null versioned master',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    versionId: '98500086134471999999RG001  0',
                    isNull: true,
                },
                getAccountIdResponse: [null, '1234'],
                called: true,
                objectVersion: 'null',
            },
            {
                it: 'should still push when we fail to get accountId',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    versionId: '98500086134471999999RG001  0',
                    isNull: true,
                },
                getAccountIdResponse: [errors.InternalError, ''],
                called: true,
                objectVersion: 'null',
            },
            {
                it: 'should ignore if producer not found',
                type: 'delete',
                key: 'object',
                md: {
                    ...objMd,
                    'x-amz-storage-class': 'dmf-v2',
                    'dataStoreName': 'dmf-v2',
                },
                getAccountIdResponse: [null, ''],
                called: false,
            },
        ].forEach(params => {
            it(params.it, () => {
                lcqp.vaultClientWrapper = {
                    getAccountId: sinon.stub().yields(...params.getAccountIdResponse),
                };
                const timestamp = new Date();
                const entry = {
                    type: params.type,
                    bucket: 'lc-queue-populator-test-bucket',
                    key: params.key,
                    value: JSON.stringify(params.md),
                    overheadFields: {
                        commitTimestamp: timestamp,
                    },
                };
                lcqp._handleDeleteOp(entry);
                assert.strictEqual(kafkaSendStub.calledOnce, params.called);
                if (!params.called) {
                    return;
                }
                const message = JSON.parse(kafkaSendStub.args[0][0][0].message);
                const expectedMessage = {
                    bucketName: 'lc-queue-populator-test-bucket',
                    objectKey: params.md.key,
                    archiveInfo: params.md.archive.archiveInfo,
                    requestId: message.requestId,
                    transitionTime: timestamp.toISOString(),
                    accountId: params.getAccountIdResponse[1],
                };
                if (params.objectVersion) {
                    expectedMessage.objectVersion = params.objectVersion;
                }
                assert.deepStrictEqual(message, expectedMessage);
            });
        });
    });
});
