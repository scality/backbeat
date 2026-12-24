'use strict';

const assert = require('assert');
const { promisify } = require('util');
const async = require('async');
const sinon = require('sinon');
const { ObjectMD, BucketInfo } = require('@scality/arsenal').models;
const { decode, encode } = require('@scality/arsenal').versioning.VersionID;
const errors = require('@scality/arsenal').errors;
const VID_SEP = require('@scality/arsenal').versioning.VersioningConstants.VersionId.Separator;

const config = require('../../config.json');
const MongoQueueProcessor = require('../../../extensions/mongoProcessor/MongoQueueProcessor');
const authdata = require('../../../conf/authdata.json');
const ObjectQueueEntry = require('../../../lib/models/ObjectQueueEntry');
const DeleteOpQueueEntry = require('../../../lib/models/DeleteOpQueueEntry');
const fakeLogger = require('../../utils/fakeLogger');
const {
    ObjectMDArchive,
    LifecycleConfiguration,
    NotificationConfiguration,
} = require('@scality/arsenal/build/lib/models');

const kafkaConfig = config.kafka;
const mongoProcessorConfig = config.extensions.mongoProcessor;
const mongoClientConfig = config.queuePopulator.mongo;
const mConfig = { topic: 'backbeat-metrics' };

const bootstrapList = config.extensions.replication.destination.bootstrapList;

const BUCKET = 'mqp-test-bucket';
const KEY = 'testkey1';
const LOCATION = 'us-east-1';
// a location holding data owned by the remote site, as the source one is
// until the copy engine pulls the version's data
const CRR_LOCATION = 'location-crr-source';
const VERSION_ID = '98445230573829999999RG001  15.144.0';
// new version id > existing version id
const NEW_VERSION_ID = '98445235075994999999RG001  14.90.2';

const mockArchive = new ObjectMDArchive(
    { archiveId: '123456789' },
    Date.now() - 3600 * 1000,
    1,
    Date.now(),
    Date.now() + 23 * 3600 * 1000,
);

const mockReplicationInfo = {
    role: 'arn:aws:iam::root:role/s3-replication-role',
    destination: `arn:aws:s3:::${BUCKET}`,
    rules: [
        {
            prefix: '',
            enabled: true,
            id: 'ZDA1YzQ4N2EtMmU1Zi00OTc0LTkxOGEtYzI0YjI0ZjI3NmY4',
            storageClass: bootstrapList[1].site,
        },
    ],
    preferredReadLocation: null,
};

class MongoClientMock {
    constructor(isIngestionBucket) {
        this._isIngestionBucket = isIngestionBucket;
        this._added = [];
        this._deleted = [];
    }

    reset() {
        this._added = [];
        this._deleted = [];
    }

    getAdded() {
        return this._added;
    }

    getDeleted() {
        return this._deleted;
    }

    getBucketAttributes(bucket, log, cb) {
        const store = {
            [BUCKET]: {
                acl: {
                    Canned: 'private',
                    FULL_CONTROL: [],
                    WRITE: [],
                    WRITE_ACP: [],
                    READ: [],
                    READ_ACP: [],
                },
                name: BUCKET,
                owner: authdata.accounts[0].canonicalID,
                ownerDisplayName: authdata.accounts[0].name,
                creationDate: '2019-04-08T16:47:13.154Z',
                mdBucketModelVersion: 10,
                transient: false,
                deleted: false,
                serverSideEncryption: null,
                versioningConfiguration: {
                    Status: 'Enabled',
                },
                locationConstraint: LOCATION,
                readLocationConstraint: null,
                cors: null,
                replicationConfiguration: mockReplicationInfo,
                lifecycleConfiguration: null,
                uid: 'ecf97531-3627-4fac-9492-e53e9dfc9470',
                isNFS: null,
                ingestion: this._isIngestionBucket ? { status: 'enabled' } : null,
            },
        };
        if (!store[bucket]) {
            return cb(errors.NoSuchBucket);
        }
        const bucketMDStr = JSON.stringify(store[bucket]);
        const bucketMD = BucketInfo.deSerialize(bucketMDStr);
        return cb(null, bucketMD);
    }

    getObject(bucket, key, params, log, cb) {
        const existingKeys = [KEY];
        if (bucket !== BUCKET) {
            return cb(errors.InternalError);
        }
        if (!existingKeys.includes(key)) {
            return cb(errors.NoSuchKey);
        }
        if (params && params.versionId && params.versionId !== VERSION_ID) {
            return cb(errors.NoSuchKey);
        }
        // we get object from mongo to determine replicationInfo.Content types.
        // use "tags" and "versionId" for determining this.
        const obj = new ObjectMD()
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setDataStoreName(LOCATION)
            .setLocation([
                {
                    key: KEY,
                    dataStoreName: LOCATION,
                    dataStoreVersionId: encode(VERSION_ID),
                },
            ]);
        return cb(null, obj._data);
    }

    deleteObject(bucket, key, params, log, cb) {
        assert.strictEqual(bucket, BUCKET);
        assert([KEY, `${KEY}${VID_SEP}${VERSION_ID}`].includes(key));
        const versionId = params && params.versionId;
        this._deleted.push({ key, versionId });
        return cb();
    }

    putObject(bucket, key, objVal, params, log, cb) {
        assert.strictEqual(bucket, BUCKET);
        let adjustedKey = key;
        // versionId will not be specified for single null versions
        if (params && params.versionId) {
            adjustedKey = `${key}${VID_SEP}${params.versionId}`;
        }
        this._added.push({ key: adjustedKey, objVal });
        return cb();
    }
}

class MongoQueueProcessorMock extends MongoQueueProcessor {
    start() {
        // mocks
        this._mongoClient = new MongoClientMock(this.mongoProcessorConfig.mode !== 'dr');
        this._mProducer = {
            close: () => {},
            publishMetrics: (metric, type, ext) => {
                this.addToMetricsStore({ metric, type, ext });
            },
        };
        this._gcProducer = {
            publishActionEntry: entry => this._gcEntries.push(entry),
        };
        this._gcEntries = [];
        this._bootstrapList = bootstrapList;
        this._metricsStore = [];
        this._startMetricsReporting();
    }

    sendMockEntry(entry, cb) {
        return this._consumer.sendMockEntry(entry, cb);
    }

    addToMetricsStore(obj) {
        this._metricsStore.push(obj);
    }

    reset() {
        this._accruedMetrics = {};
        this._gcEntries = [];
        this._mongoClient.reset();
    }

    resetMetricsStore() {
        this._metricsStore = [];
    }

    getAdded() {
        return this._mongoClient.getAdded();
    }

    getDeleted() {
        return this._mongoClient.getDeleted();
    }

    getGcEntries() {
        return this._gcEntries;
    }

    getMetricsStore() {
        return this._metricsStore;
    }
}

describe('MongoQueueProcessor', function mqp() {
    this.timeout(5000);

    let mqp;
    let mongoClient;

    before(() => {
        mqp = new MongoQueueProcessorMock(kafkaConfig, mongoProcessorConfig, mongoClientConfig, mConfig);
        mqp.start();

        mongoClient = mqp._mongoClient;
    });

    afterEach(() => {
        mqp.reset();
        sinon.restore();
    });

    describe('::_getZenkoObjectMetadata', () => {
        it('should return an error if key does not exist in mongo', done => {
            const key = 'nonexistant';
            const objmd = new ObjectMD().setKey(key);
            const entry = new ObjectQueueEntry(BUCKET, key, objmd);
            mqp._getZenkoObjectMetadata(fakeLogger, entry, VERSION_ID, (err, res) => {
                assert.ok(err?.is?.NoSuchKey);

                assert.strictEqual(res, undefined);
                return done();
            });
        });

        it('should return an error if version id of object does not exist in mongo', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const objmd = new ObjectMD().setKey(KEY).setVersionId(NEW_VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            mqp._getZenkoObjectMetadata(fakeLogger, entry, NEW_VERSION_ID, (err, res) => {
                assert.ok(err?.is?.NoSuchKey);

                assert.strictEqual(res, undefined);
                return done();
            });
        });

        it('should return object metadata for existing version', done => {
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const objmd = new ObjectMD().setKey(KEY).setVersionId(VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            mqp._getZenkoObjectMetadata(fakeLogger, entry, VERSION_ID, (err, res) => {
                assert.ifError(err);

                assert(res);
                assert.strictEqual(res.versionId, VERSION_ID);
                return done();
            });
        });

        it('should return object metadata for existing version from DeleteOpQueueEntry', done => {
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
            mqp._getZenkoObjectMetadata(fakeLogger, entry, VERSION_ID, (err, res) => {
                assert.ifError(err);

                assert(res);
                assert.strictEqual(res.versionId, VERSION_ID);
                return done();
            });
        });

        it('should return object metadata for null "master" version', done => {
            const versionKey = `${KEY}`;
            const objmd = new ObjectMD().setKey(KEY);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            mqp._getZenkoObjectMetadata(fakeLogger, entry, null, (err, res) => {
                assert.ifError(err);

                assert(res);
                assert.strictEqual(res.versionId, VERSION_ID);
                return done();
            });
        });

        it('should return object metadata for null "suspended" version', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const objmd = new ObjectMD()
                .setKey(KEY)
                .setVersionId(NEW_VERSION_ID)
                .setNullVersionId(NEW_VERSION_ID)
                .setIsNull(true);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            const versionId = mqp._policy.targetVersionId(entry);
            mqp._getZenkoObjectMetadata(fakeLogger, entry, versionId, (err, res) => {
                assert.ifError(err);

                assert(res);
                assert.strictEqual(res.versionId, VERSION_ID);
                return done();
            });
        });
    });

    describe('::_processObjectQueueEntry', () => {
        function validateMetricReport(type, done) {
            // only 2 types of metric type reports
            assert(type === 'completed' || type === 'pendingOnly');

            const expectedMetricStore = [
                {
                    ext: 'ingestion',
                    metric: {
                        [LOCATION]: { ops: 1 },
                    },
                    type,
                },
            ];

            const checker = setInterval(() => {
                const ms = mqp.getMetricsStore();
                if (ms.length !== 0) {
                    clearInterval(checker);
                    assert.deepStrictEqual(expectedMetricStore, ms);
                    done();
                }
            }, 1000);
        }

        afterEach(() => {
            mqp.resetMetricsStore();
            sinon.restore();
        });

        it('should save to mongo a new version entry and update fields', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const objmd = new ObjectMD().setAcl().setKey(KEY).setVersionId(NEW_VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 1);
                    const objVal = added[0].objVal;
                    assert.strictEqual(added[0].key, versionKey);
                    // key shall now be always populated
                    assert.deepStrictEqual(objVal.key, KEY);
                    // acl should reset
                    assert.deepStrictEqual(objVal.acl, new ObjectMD().getAcl());
                    // owner md should update
                    assert.strictEqual(objVal['owner-display-name'], authdata.accounts[0].name);
                    assert.strictEqual(objVal['owner-id'], authdata.accounts[0].canonicalID);
                    // dataStoreName should update
                    assert.strictEqual(objVal.dataStoreName, LOCATION);
                    // locations should update, no data in object
                    assert.strictEqual(objVal.location.length, 1);
                    const loc = objVal.location[0];
                    assert.strictEqual(loc.key, KEY);
                    assert.strictEqual(loc.size, 0);
                    assert.strictEqual(loc.start, 0);
                    assert.strictEqual(loc.dataStoreName, LOCATION);
                    assert.strictEqual(loc.dataStoreType, 'aws_s3');
                    assert.strictEqual(decode(loc.dataStoreVersionId), NEW_VERSION_ID);

                    const repInfo = objVal.replicationInfo;
                    // replication info should update
                    assert.strictEqual(repInfo.status, 'PENDING');
                    assert.deepStrictEqual(repInfo.backends, [
                        {
                            site: bootstrapList[1].site,
                            status: 'PENDING',
                            dataStoreVersionId: '',
                        },
                    ]);
                    // size of object is 0 and is a new version
                    assert.deepStrictEqual(repInfo.content, ['METADATA']);

                    validateMetricReport('completed', done);
                },
            );
        });

        it('should save to mongo a new object key with data', done => {
            const objKey = `new-${KEY}`;
            const versionKey = `new-${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const contentLength = 110;
            const contentMD5 = '7cccfcef3abdfaba48b2d193cb146074';
            const objLocations = [
                {
                    key: objKey,
                    start: 0,
                    size: 50,
                    dataStoreName: LOCATION,
                    dataStoreETag: `1:${contentMD5}`,
                    dataStoreVersionId: encode(NEW_VERSION_ID),
                },
                {
                    key: objKey,
                    start: 50,
                    size: 50,
                    dataStoreName: LOCATION,
                    dataStoreETag: `2:${contentMD5}`,
                    dataStoreVersionId: encode(NEW_VERSION_ID),
                },
                {
                    key: objKey,
                    start: 100,
                    size: 50,
                    dataStoreName: LOCATION,
                    dataStoreETag: `3:${contentMD5}`,
                    dataStoreVersionId: encode(NEW_VERSION_ID),
                },
            ];
            const objmd = new ObjectMD()
                .setKey(objKey)
                .setVersionId(NEW_VERSION_ID)
                .setContentLength(contentLength)
                .setContentMd5(contentMD5)
                .setLocation(objLocations);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 1);
                    const obj = added[0];
                    // since specifying content-length, should update Content
                    const repInfo = obj.objVal.replicationInfo;
                    assert.deepStrictEqual(repInfo.content, ['DATA', 'METADATA']);

                    // assert location data
                    assert.strictEqual(obj.objVal.location.length, 1);
                    const loc = obj.objVal.location[0];
                    assert.strictEqual(loc.key, objKey);
                    assert.strictEqual(loc.size, contentLength);
                    assert.strictEqual(loc.start, 0);
                    assert.strictEqual(loc.dataStoreName, LOCATION);
                    assert.strictEqual(loc.dataStoreType, 'aws_s3');
                    assert.strictEqual(loc.dataStoreETag, `1:${contentMD5}`);
                    assert.strictEqual(decode(loc.dataStoreVersionId), NEW_VERSION_ID);
                    validateMetricReport('completed', done);
                },
            );
        });

        // if specifying same version id, and same object tags, we consider
        // this a duplicate entry
        it('should not save to mongo if considered a duplicate', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            // specify existing tags
            const objmd = new ObjectMD().setKey(KEY).setVersionId(VERSION_ID).setTags({ mytag: 'mytags-value' });
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 0);

                    validateMetricReport('pendingOnly', done);
                },
            );
        });

        it('should save md-only delete tagging updates to mongo', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            // no object tags in new entry w/ same version id
            const objmd = new ObjectMD().setKey(KEY).setVersionId(VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const added = mqp.getAdded();
                    const objVal = added[0].objVal;
                    assert.strictEqual(added.length, 1);
                    assert.deepStrictEqual(objVal.replicationInfo.content, ['METADATA', 'DELETE_TAGGING']);

                    validateMetricReport('completed', done);
                },
            );
        });

        it('should save md-only put tagging updates to mongo', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            // change the value of a tag
            const objmd = new ObjectMD().setKey(KEY).setVersionId(VERSION_ID).setTags({ mytag: 'new-tag-value' });
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const added = mqp.getAdded();
                    const objVal = added[0].objVal;
                    assert.strictEqual(added.length, 1);
                    assert.deepStrictEqual(objVal.replicationInfo.content, ['METADATA', 'PUT_TAGGING']);

                    validateMetricReport('completed', done);
                },
            );
        });

        it('should save a null version with internal version id', done => {
            const nullVersionId = '99999999999999999999RG001  ';
            const versionKey = `${KEY}${VID_SEP}${nullVersionId}`;
            const objmd = new ObjectMD().setKey(KEY).setVersionId(nullVersionId);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 1);
                    const objVal = added[0].objVal;
                    assert.strictEqual(objVal.location.length, 1);
                    const loc = objVal.location[0];
                    assert.strictEqual(decode(loc.dataStoreVersionId), nullVersionId);
                    validateMetricReport('completed', done);
                },
            );
        });

        it('should fail when mongo is not available', done => {
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const objmd = new ObjectMD().setAcl().setKey(KEY).setVersionId(VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            const getObject = sinon.stub(mongoClient, 'getObject').yields(errors.InternalError);
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ok(err?.is?.InternalError);

                    sinon.assert.calledOnce(getObject);
                    assert.strictEqual(getObject.getCall(0).args[0], BUCKET);
                    assert.strictEqual(getObject.getCall(0).args[1], KEY);
                    assert.strictEqual(getObject.getCall(0).args[2].versionId, VERSION_ID);

                    validateMetricReport('pendingOnly', done);
                },
            );
        });

        it('should save to mongo a new version entry when no replication', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const objmd = new ObjectMD().setAcl().setKey(KEY).setVersionId(NEW_VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            const getObject = sinon.stub(mongoClient, 'getObject').yields(errors.InternalError);
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => next(null, bucketInfo.setReplicationConfiguration(null)),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);
                    sinon.assert.notCalled(getObject);
                    assert.deepStrictEqual(mqp.getGcEntries(), []);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 1);
                    const objVal = added[0].objVal;
                    assert.strictEqual(added[0].key, versionKey);
                    // key shall now be always populated
                    assert.deepStrictEqual(objVal.key, KEY);
                    // acl should reset
                    assert.deepStrictEqual(objVal.acl, new ObjectMD().getAcl());
                    // owner md should update
                    assert.strictEqual(objVal['owner-display-name'], authdata.accounts[0].name);
                    assert.strictEqual(objVal['owner-id'], authdata.accounts[0].canonicalID);
                    // dataStoreName should update
                    assert.strictEqual(objVal.dataStoreName, LOCATION);
                    // locations should update, no data in object
                    assert.strictEqual(objVal.location.length, 1);
                    const loc = objVal.location[0];
                    assert.strictEqual(loc.key, KEY);
                    assert.strictEqual(loc.size, 0);
                    assert.strictEqual(loc.start, 0);
                    assert.strictEqual(loc.dataStoreName, LOCATION);
                    assert.strictEqual(loc.dataStoreType, 'aws_s3');
                    assert.strictEqual(decode(loc.dataStoreVersionId), NEW_VERSION_ID);

                    // replication info should be empty
                    const repInfo = objVal.replicationInfo;
                    assert.strictEqual(repInfo.status, '');
                    assert.deepStrictEqual(repInfo.backends, []);
                    assert.deepStrictEqual(repInfo.content, []);

                    done();
                },
            );
        });

        it('should save to mongo a new version entry when scal-version-id not found', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const objmd = new ObjectMD().setAcl().setKey(KEY).setVersionId(NEW_VERSION_ID);
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd).setUserMetadata({
                'x-amz-meta-scal-version-id': encode(VERSION_ID),
            });
            const getObject = sinon.stub(mongoClient, 'getObject').yields(errors.NoSuchKey);
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => next(null, bucketInfo.setReplicationConfiguration(null)),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    sinon.assert.calledOnce(getObject);
                    assert.strictEqual(getObject.getCall(0).args[0], BUCKET);
                    assert.strictEqual(getObject.getCall(0).args[1], KEY);
                    assert.strictEqual(getObject.getCall(0).args[2].versionId, VERSION_ID);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 1);
                    const objVal = added[0].objVal;
                    assert.strictEqual(added[0].key, versionKey);
                    // key shall now be always populated
                    assert.deepStrictEqual(objVal.key, KEY);
                    // acl should reset
                    assert.deepStrictEqual(objVal.acl, new ObjectMD().getAcl());
                    // owner md should update
                    assert.strictEqual(objVal['owner-display-name'], authdata.accounts[0].name);
                    assert.strictEqual(objVal['owner-id'], authdata.accounts[0].canonicalID);
                    // dataStoreName should update
                    assert.strictEqual(objVal.dataStoreName, LOCATION);
                    // locations should update, no data in object
                    assert.strictEqual(objVal.location.length, 1);
                    const loc = objVal.location[0];
                    assert.strictEqual(loc.key, KEY);
                    assert.strictEqual(loc.size, 0);
                    assert.strictEqual(loc.start, 0);
                    assert.strictEqual(loc.dataStoreName, LOCATION);
                    assert.strictEqual(loc.dataStoreType, 'aws_s3');
                    assert.strictEqual(decode(loc.dataStoreVersionId), NEW_VERSION_ID);

                    // replication info should be empty
                    const repInfo = objVal.replicationInfo;
                    assert.strictEqual(repInfo.status, '');
                    assert.deepStrictEqual(repInfo.backends, []);
                    assert.deepStrictEqual(repInfo.content, []);

                    done();
                },
            );
        });

        it('should not update restored entry', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const objmd = new ObjectMD()
                .setAcl()
                .setKey(KEY)
                .setVersionId(NEW_VERSION_ID)
                .setUserMetadata({ 'x-amz-meta-scal-version-id': encode(VERSION_ID) });
            const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
            const getObject = sinon.stub(mongoClient, 'getObject').yields(
                null,
                new ObjectMD()
                    .setKey(KEY)
                    .setVersionId(VERSION_ID)
                    .setDataStoreName(LOCATION)
                    .setAmzStorageClass('cold')
                    .setArchive(mockArchive)
                    .setLocation([
                        {
                            key: KEY,
                            start: 0,
                            size: 50,
                            dataStoreName: LOCATION,
                            dataStoreVersionId: NEW_VERSION_ID,
                        },
                    ])._data,
            );
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => next(null, bucketInfo.setReplicationConfiguration(null)),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    sinon.assert.calledOnce(getObject);
                    assert.strictEqual(getObject.getCall(0).args[0], BUCKET);
                    assert.strictEqual(getObject.getCall(0).args[1], KEY);
                    assert.strictEqual(getObject.getCall(0).args[2].versionId, VERSION_ID);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 0);

                    done();
                },
            );
        });

        it('should update tags on restored entry', done => {
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const entry = new ObjectQueueEntry(
                BUCKET,
                versionKey,
                new ObjectMD()
                    .setAcl()
                    .setKey(KEY)
                    .setTags({ mytag: 'mytags-value' })
                    .setVersionId(NEW_VERSION_ID)
                    .setUserMetadata({ 'x-amz-meta-scal-version-id': encode(VERSION_ID) }),
            );
            const objmd = new ObjectMD()
                .setKey(KEY)
                .setVersionId(VERSION_ID)
                .setDataStoreName(LOCATION)
                .setAmzStorageClass('cold')
                .setArchive(mockArchive)
                .setLocation([
                    {
                        key: KEY,
                        start: 0,
                        size: 50,
                        dataStoreName: LOCATION,
                        dataStoreVersionId: NEW_VERSION_ID,
                    },
                ]);
            const getObject = sinon.stub(mongoClient, 'getObject').yields(null, objmd.getValue());
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    sinon.assert.calledOnce(getObject);
                    assert.strictEqual(getObject.getCall(0).args[0], BUCKET);
                    assert.strictEqual(getObject.getCall(0).args[1], KEY);
                    assert.strictEqual(getObject.getCall(0).args[2].versionId, VERSION_ID);

                    const added = mqp.getAdded();
                    assert.strictEqual(added.length, 1);

                    // Expect tags and replicationInfo to have been updated
                    const objVal = added[0].objVal;
                    assert.deepStrictEqual(
                        objVal,
                        objmd
                            .setTags({ mytag: 'mytags-value' })
                            .setReplicationInfo({
                                backends: [
                                    {
                                        dataStoreVersionId: '',
                                        site: 'test-site-2',
                                        status: 'PENDING',
                                    },
                                ],
                                content: ['METADATA', 'PUT_TAGGING'],
                                isNFS: null,
                                role: 'arn:aws:iam::root:role/s3-replication-role',
                                status: 'PENDING',
                            })
                            .getValue(),
                    );

                    done();
                },
            );
        });
    });

    describe('::_processDeleteOpQueueEntry', () => {
        [
            {
                title: '',
                patchBucketInfo: (bucketInfo, next) => next(null, bucketInfo),
                options: { doesNotNeedOpogUpdate: true, versionId: VERSION_ID },
            },
            {
                title: ' with bucket notification',
                patchBucketInfo: (bucketInfo, next) =>
                    next(
                        null,
                        Object.assign(bucketInfo, { notificationConfiguration: new NotificationConfiguration() }),
                    ),
                options: { versionId: VERSION_ID },
            },
            {
                title: ' with lifecycle configuration',
                patchBucketInfo: (bucketInfo, next) =>
                    next(
                        null,
                        Object.assign(bucketInfo, {
                            lifecycleConfiguration: new LifecycleConfiguration(null, null, {
                                replicationEndpoints: [],
                            }),
                        }),
                    ),
                options: { doesNotNeedOpogUpdate: true, versionId: VERSION_ID },
            },
        ].forEach(({ title, patchBucketInfo, options }) =>
            it(`should delete an existing versioned object from mongo${title}`, done => {
                // use existing version id
                const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
                const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
                const deleteObject = sinon.stub(mongoClient, 'deleteObject').callThrough();
                async.waterfall(
                    [
                        next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                        patchBucketInfo,
                        (bucketInfo, next) =>
                            mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                    ],
                    err => {
                        assert.ifError(err);

                        const deleted = mqp.getDeleted();
                        assert.strictEqual(deleted.length, 1);
                        assert.strictEqual(deleted[0].key, KEY);
                        assert.strictEqual(deleted[0].versionId, VERSION_ID);

                        sinon.assert.calledOnce(deleteObject);
                        assert.deepStrictEqual(deleteObject.getCall(0).args[2], options);

                        done();
                    },
                );
            }),
        );

        it('should leave the data of a deleted object to the source', done => {
            // the object is still stored on the source location, which the
            // source system reclaims itself
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);
                    assert.strictEqual(mqp.getDeleted().length, 1);
                    assert.strictEqual(mqp.getGcEntries().length, 0);
                    done();
                },
            );
        });

        it('should delete an existing non versioned object from mongo', done => {
            const objmd = new ObjectMD().setKey(KEY).setDataStoreName(LOCATION);
            const entry = new DeleteOpQueueEntry(BUCKET, KEY);
            sinon.stub(mqp._mongoClient, 'getObject').yields(
                null,
                objmd
                    .setLocation([
                        {
                            key: KEY,
                            dataStoreVersionId: '',
                            dataStoreName: LOCATION,
                        },
                    ])
                    .getValue(),
            );
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const deleted = mqp.getDeleted();
                    assert.strictEqual(deleted.length, 1);
                    assert.strictEqual(deleted[0].key, KEY);
                    assert.strictEqual(deleted[0].versionId, undefined);
                    done();
                },
            );
        });

        it('should use scal-version-id overhead field', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${NEW_VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey, {
                'x-amz-meta-scal-version-id': encode(VERSION_ID),
            });
            const getObject = sinon.stub(mongoClient, 'getObject').yields(
                null,
                new ObjectMD()
                    .setKey(KEY)
                    .setVersionId(VERSION_ID)
                    .setDataStoreName(LOCATION)
                    .setLocation([
                        {
                            key: KEY,
                            dataStoreVersionId: encode(NEW_VERSION_ID),
                            dataStoreName: LOCATION,
                        },
                    ])
                    .setAmzStorageClass('cold')
                    .setArchive(mockArchive)
                    .getValue(),
            );
            const deleteObject = sinon.stub(mongoClient, 'deleteObject').callThrough();
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    sinon.assert.calledOnce(getObject);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[0], BUCKET);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[1], KEY);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[2], {
                        versionId: VERSION_ID,
                    });

                    sinon.assert.calledOnce(deleteObject);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[0], BUCKET);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[1], KEY);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[2], {
                        versionId: VERSION_ID,
                    });

                    done();
                },
            );
        });

        it('should not delete object from mongo when object is archived', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
            sinon
                .stub(mqp._mongoClient, 'getObject')
                .yields(
                    null,
                    new ObjectMD()
                        .setKey(KEY)
                        .setVersionId(VERSION_ID)
                        .setDataStoreName('cold')
                        .setAmzStorageClass('cold')
                        .setArchive(mockArchive)
                        .setLocation([])
                        .getValue(),
                );
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const deleted = mqp.getDeleted();
                    assert.strictEqual(deleted.length, 0);
                    done();
                },
            );
        });

        it('should not delete object from mongo when object is in another location', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
            sinon.stub(mqp._mongoClient, 'getObject').yields(
                null,
                new ObjectMD()
                    .setKey(KEY)
                    .setVersionId(VERSION_ID)
                    .setDataStoreName('cold')
                    .setLocation([
                        {
                            key: KEY,
                            dataStoreVersionId: encode(VERSION_ID),
                            dataStoreName: LOCATION,
                        },
                    ])
                    .setAmzStorageClass('cold')
                    .setArchive(mockArchive)
                    .getValue(),
            );
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    const deleted = mqp.getDeleted();
                    assert.strictEqual(deleted.length, 0);
                    done();
                },
            );
        });

        it('should not fail if object to delete does not exist anymore in mongo', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
            const deleteObject = sinon.stub(mongoClient, 'deleteObject').yields(errors.NoSuchKey);
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ifError(err);

                    assert.ok(deleteObject.calledOnce);
                    assert.strictEqual(deleteObject.getCall(0).args[0], BUCKET);
                    assert.strictEqual(deleteObject.getCall(0).args[1], KEY);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[2], {
                        doesNotNeedOpogUpdate: true,
                        versionId: VERSION_ID,
                    });

                    done();
                },
            );
        });

        it('should fail if deleteObject fails', done => {
            // use existing version id
            const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
            const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
            const deleteObject = sinon.stub(mongoClient, 'deleteObject').yields(errors.InternalError);
            async.waterfall(
                [
                    next => mongoClient.getBucketAttributes(BUCKET, fakeLogger, next),
                    (bucketInfo, next) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, next),
                ],
                err => {
                    assert.ok(err?.is?.InternalError);

                    assert.ok(deleteObject.calledOnce);
                    assert.strictEqual(deleteObject.getCall(0).args[0], BUCKET);
                    assert.strictEqual(deleteObject.getCall(0).args[1], KEY);
                    assert.deepStrictEqual(deleteObject.getCall(0).args[2], {
                        doesNotNeedOpogUpdate: true,
                        versionId: VERSION_ID,
                    });

                    done();
                },
            );
        });
    });

    describe('::_getBucketInfo', () => {
        it('should memoize bucket info', done => {
            const objmd = new ObjectMD();
            const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);
            const bucketMemState = mqp._bucketMemState;
            // bucket should not be memoized
            assert.strictEqual(bucketMemState.getBucketInfo(BUCKET), undefined);

            mqp._getBucketInfo(entry, fakeLogger, (err, bucketInfo) => {
                assert.ifError(err);
                // has it memoized?
                const bucketInfoInMem = bucketMemState.getBucketInfo(BUCKET);
                assert(bucketInfoInMem);
                const location = bucketInfoInMem.getLocationConstraint();
                const repConfig = bucketInfoInMem.getReplicationConfiguration();
                assert(location);
                assert(repConfig);
                assert.deepStrictEqual(bucketInfoInMem, bucketInfo);
                assert.strictEqual(location, LOCATION);
                assert.deepStrictEqual(repConfig, mockReplicationInfo);
                done();
            });
        });
    });
});

describe('MongoQueueProcessor in dr mode', function drMode() {
    this.timeout(5000);

    let mqp;
    let mongoClient;

    before(() => {
        mqp = new MongoQueueProcessorMock(
            kafkaConfig,
            { ...mongoProcessorConfig, mode: 'dr' },
            mongoClientConfig,
            mConfig,
        );
        mqp.start();

        mongoClient = mqp._mongoClient;
    });

    afterEach(() => {
        mqp.reset();
        sinon.restore();
    });

    function processEntry(entry, next) {
        return async.waterfall(
            [
                cb => mongoClient.getBucketAttributes(BUCKET, fakeLogger, cb),
                (bucketInfo, cb) => mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, cb),
            ],
            next,
        );
    }

    it('should apply a new object as the source describes it', done => {
        const key = 'dr-new-key';
        const versionKey = `${key}${VID_SEP}${VERSION_ID}`;
        const objmd = new ObjectMD()
            .setKey(key)
            .setVersionId(VERSION_ID)
            .setOwnerId('source-owner-id')
            .setOwnerDisplayName('source-owner')
            .setDataStoreName('cold-location')
            // ACLs are not replicated: the matrix in the design resets them
            .setAcl({ Canned: '', FULL_CONTROL: ['source-grantee'], WRITE_ACP: [], READ: [], READ_ACP: [] });
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            const { objVal } = added[0];
            assert.strictEqual(objVal['owner-id'], 'source-owner-id');
            assert.strictEqual(objVal['owner-display-name'], 'source-owner');
            assert.strictEqual(objVal.dataStoreName, 'cold-location');
            assert.deepStrictEqual(objVal.acl, new ObjectMD().getAcl());
            done();
        });
    });

    it('should keep the stored placement when updating an object whose data was pulled', done => {
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        // the copy engine has since moved the object to a local location, so
        // the entry's own placement must not be written back
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setDataStoreName('source-site')
            .setLocation([{ key: KEY, dataStoreName: 'source-site' }])
            .setLegalHold(true);
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            const { objVal } = added[0];
            // placement from the stored document
            assert.strictEqual(objVal.dataStoreName, LOCATION);
            assert.strictEqual(objVal.location[0].dataStoreName, LOCATION);
            // mutable metadata from the entry
            assert.strictEqual(objVal.legalHold, true);
            assert.deepStrictEqual(mqp.getGcEntries(), []);
            done();
        });
    });

    it('should rewrite a replayed entry as it stands', done => {
        // at-least-once delivery means the same entry arrives twice; the second
        // writes the document back unchanged
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setDataStoreName(LOCATION);
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        processEntry(entry, err => {
            assert.ifError(err);
            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            assert.deepStrictEqual(added[0].objVal.tags, { mytag: 'mytags-value' });
            done();
        });
    });

    it('should take the entry placement for a version still on the source', done => {
        // data not pulled yet, so the source still describes where it is:
        // this is the production-side archive of an already-replicated version
        sinon
            .stub(mongoClient, 'getObject')
            .callsFake((b, k, p, l, cb) =>
                cb(
                    null,
                    new ObjectMD()
                        .setKey(KEY)
                        .setVersionId(VERSION_ID)
                        .setTags({ mytag: 'mytags-value' })
                        .setDataStoreName(CRR_LOCATION)._data,
                ),
            );
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setDataStoreName('cold-location');
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            assert.strictEqual(added[0].objVal.dataStoreName, 'cold-location');
            done();
        });
    });

    it('should not skip an update that only changes the object lock', done => {
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        // same tags as the stored object: the ingestion diff would call this a
        // duplicate and drop the retention with it
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setRetentionMode('GOVERNANCE')
            .setRetentionDate('2099-01-01T00:00:00.000Z');
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            assert.strictEqual(added[0].objVal.retentionMode, 'GOVERNANCE');
            assert.strictEqual(added[0].objVal.retentionDate, '2099-01-01T00:00:00.000Z');
            done();
        });
    });

    it('should read the stored object even when the bucket has no replication configuration', done => {
        const getObject = sinon.spy(mongoClient, 'getObject');
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setLegalHold(true);
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        async.waterfall(
            [
                cb => mongoClient.getBucketAttributes(BUCKET, fakeLogger, cb),
                (bucketInfo, cb) => {
                    sinon.stub(bucketInfo, 'getReplicationConfiguration').returns(null);
                    return mqp._processObjectQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, cb);
                },
            ],
            err => {
                assert.ifError(err);

                sinon.assert.called(getObject);
                // the merge happened, so the entry was recognised as an update
                assert.strictEqual(mqp.getAdded()[0].objVal.dataStoreName, LOCATION);
                done();
            },
        );
    });

    it('should ignore a scal version id the source object carries', done => {
        // production may itself have ingested or cold-restored this object, so
        // it can carry a scal version id of its own; it names a version of the
        // system production ingested from, not anything here
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setLegalHold(true)
            .setUserMetadata({
                'x-amz-meta-scal-version-id': encode(NEW_VERSION_ID),
            });
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);
        const getObject = sinon.spy(mongoClient, 'getObject');

        processEntry(entry, err => {
            assert.ifError(err);

            // read, and written back, on the version the entry names
            assert.strictEqual(getObject.getCall(0).args[2].versionId, VERSION_ID);
            assert.strictEqual(mqp.getAdded()[0].key, `${KEY}${VID_SEP}${VERSION_ID}`);
            done();
        });
    });

    it("should delete an object whose location differs from the bucket's", done => {
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        const entry = new DeleteOpQueueEntry(BUCKET, versionKey);
        sinon.stub(mongoClient, 'getObject').callsFake((b, k, p, l, cb) =>
            cb(
                null,
                new ObjectMD()
                    .setKey(KEY)
                    .setVersionId(VERSION_ID)
                    // cold, or still pointing at the source: never the bucket's
                    // own location constraint
                    .setDataStoreName('cold-location')
                    .setLocation(null)._data,
            ),
        );

        async.waterfall(
            [
                cb => mongoClient.getBucketAttributes(BUCKET, fakeLogger, cb),
                (bucketInfo, cb) => mqp._processDeleteOpQueueEntry(fakeLogger, entry, LOCATION, bucketInfo, cb),
            ],
            err => {
                assert.ifError(err);

                const deleted = mqp.getDeleted();
                assert.strictEqual(deleted.length, 1);
                assert.strictEqual(deleted[0].versionId, VERSION_ID);
                done();
            },
        );
    });

    describe('reclaiming the data of a deleted object', () => {
        const LOCAL_PART = {
            key: 'pulled-data-key',
            size: 12,
            start: 0,
            dataStoreName: LOCATION,
            dataStoreETag: '1:9e107d9d372bb6826bd81d3542a419d6',
        };

        function deleteStored(key, objMD, next) {
            sinon.stub(mongoClient, 'getObject').yields(null, objMD._data);
            async.waterfall(
                [
                    cb => mongoClient.getBucketAttributes(BUCKET, fakeLogger, cb),
                    (bucketInfo, cb) =>
                        mqp._processDeleteOpQueueEntry(
                            fakeLogger,
                            new DeleteOpQueueEntry(BUCKET, key),
                            LOCATION,
                            bucketInfo,
                            cb,
                        ),
                ],
                next,
            );
        }

        const storedVersion = () =>
            new ObjectMD()
                .setKey(KEY)
                .setVersionId(VERSION_ID)
                .setOwnerId('source-owner-id')
                .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
                .setLastModified('2026-09-01T10:00:00.000Z');

        it('should reclaim the data pulled to this site', done => {
            const objMD = storedVersion().setDataStoreName(LOCATION).setLocation([LOCAL_PART]);

            deleteStored(`${KEY}${VID_SEP}${VERSION_ID}`, objMD, err => {
                assert.ifError(err);
                assert.strictEqual(mqp.getDeleted().length, 1);

                const gcEntries = mqp.getGcEntries();
                assert.strictEqual(gcEntries.length, 1);
                const gcEntry = gcEntries[0];
                assert.strictEqual(gcEntry.getActionType(), 'deleteData');
                assert.deepStrictEqual(gcEntry.getAttribute('target.locations'), [LOCAL_PART]);
                assert.strictEqual(gcEntry.getAttribute('target.owner'), 'source-owner-id');
                assert.deepStrictEqual(gcEntry.getAttribute('source'), {
                    bucket: BUCKET,
                    objectKey: KEY,
                    storageClass: LOCATION,
                });
                assert.strictEqual(gcEntry.getAttribute('serviceName'), 'md-ingestion');
                assert.strictEqual(gcEntry.getContextAttribute('versionId'), encode(VERSION_ID));
                assert.strictEqual(gcEntry.getContextAttribute('ruleType'), 'pullReplication');
                done();
            });
        });

        it('should not reclaim the data of a version still on the source', done => {
            const objMD = storedVersion()
                .setDataStoreName(CRR_LOCATION)
                .setLocation([{ ...LOCAL_PART, dataStoreName: CRR_LOCATION }]);

            deleteStored(`${KEY}${VID_SEP}${VERSION_ID}`, objMD, err => {
                assert.ifError(err);
                assert.strictEqual(mqp.getDeleted().length, 1);
                assert.strictEqual(mqp.getGcEntries().length, 0);
                done();
            });
        });

        it('should not reclaim the data of a cold object', done => {
            // restored: the data comes back as a local part of a cold object
            const objMD = storedVersion()
                .setDataStoreName('location-dmf-v1')
                .setArchive(mockArchive)
                .setLocation([LOCAL_PART]);

            deleteStored(`${KEY}${VID_SEP}${VERSION_ID}`, objMD, err => {
                assert.ifError(err);
                assert.strictEqual(mqp.getDeleted().length, 1);
                assert.strictEqual(mqp.getGcEntries().length, 0);
                done();
            });
        });

        it('should leave the data of a master to its version', done => {
            const objMD = storedVersion().setDataStoreName(LOCATION).setLocation([LOCAL_PART]);

            deleteStored(KEY, objMD, err => {
                assert.ifError(err);
                assert.strictEqual(mqp.getDeleted().length, 1);
                assert.strictEqual(mqp.getGcEntries().length, 0);
                done();
            });
        });
    });

    describe('reclaiming the data of a replaced object', () => {
        const processPut = promisify(processEntry);
        const localPart = { dataStoreName: LOCATION, key: 'local-data', size: 12, dataStoreVersionId: 'old' };
        const replacement = parts =>
            new ObjectQueueEntry(
                BUCKET,
                KEY,
                new ObjectMD()
                    .setKey(KEY)
                    .setDataStoreName(LOCATION)
                    .setLocation(parts)
                    .setLastModified('2026-09-02T10:00:00.000Z'),
            );

        function storeObject(parts, versionId) {
            const objMD = new ObjectMD()
                .setKey(KEY)
                .setDataStoreName(LOCATION)
                .setLocation(parts)
                .setLastModified('2026-09-01T10:00:00.000Z');
            if (versionId) {
                objMD.setVersionId(versionId);
            }
            sinon.stub(mongoClient, 'getObject').yields(null, objMD.getValue());
        }

        it('should reclaim old hot data when the data locations change', async () => {
            const archivedAndTransitioning = new ObjectMD()
                .setKey(KEY)
                .setDataStoreName(LOCATION)
                .setLocation([localPart])
                .setArchive(mockArchive)
                .setTransitionInProgress(true)
                .setLastModified('2026-09-01T10:00:00.000Z');
            sinon.stub(mongoClient, 'getObject').yields(null, archivedAndTransitioning.getValue());

            await processPut(replacement([{ ...localPart, key: 'new-data', dataStoreVersionId: 'new' }]));

            const entries = mqp.getGcEntries();
            assert.strictEqual(entries.length, 1);
            assert.deepStrictEqual(entries[0].getAttribute('target.locations'), [localPart]);
        });

        it('should only reclaim the parts the replacement no longer references', async () => {
            const keptPart = { ...localPart, key: 'kept-data', start: 12 };
            storeObject([localPart, keptPart]);

            // the kept part may come back with other fields, as on a self-copy of an encrypted object
            await processPut(
                replacement([
                    { ...keptPart, masterKeyId: 'kms-key', algorithm: 'aws:kms' },
                    { ...localPart, key: 'new-data' },
                ]),
            );

            const entries = mqp.getGcEntries();
            assert.strictEqual(entries.length, 1);
            assert.deepStrictEqual(entries[0].getAttribute('target.locations'), [localPart]);
        });

        it('should not reclaim anything when the replacement keeps all the parts', async () => {
            storeObject([localPart]);

            await processPut(replacement([{ ...localPart, masterKeyId: 'kms-key', algorithm: 'aws:kms' }]));

            assert.strictEqual(mqp.getAdded().length, 1);
            assert.deepStrictEqual(mqp.getGcEntries(), []);
        });

        it('should not reclaim data when the metadata put fails', async () => {
            storeObject([localPart]);
            sinon.stub(mongoClient, 'putObject').yields(errors.InternalError);

            await assert.rejects(processPut(replacement([{ ...localPart, key: 'new-data' }])), errors.InternalError);
            assert.deepStrictEqual(mqp.getGcEntries(), []);
        });

        it('should not reclaim data that belongs to a version on a master write', async () => {
            storeObject([localPart], VERSION_ID);

            await processPut(replacement([{ ...localPart, key: 'new-data' }]));
            assert.strictEqual(mqp.getAdded().length, 1);
            assert.deepStrictEqual(mqp.getGcEntries(), []);
        });
    });

    // a cold object with no version of its own, restored on this site
    const STORED_ARCHIVE = { archiveInfo: { archiveId: 'stored-archive', archiveVersion: 1 } };
    const STORED_LAST_MODIFIED = '2026-09-01T10:00:00.000Z';
    const REWRITE_ARCHIVE = { archiveInfo: { archiveId: 'rewrite-archive', archiveVersion: 2 } };
    const REWRITE_LAST_MODIFIED = '2026-09-02T10:00:00.000Z';

    it('should apply a null master and then its own version as one document', done => {
        // versioning suspended on the source: the null master is written as a
        // version of its own, so when the source later gives it a document of
        // its own -- the same version -- that entry updates what the master
        // created, and the second write is the first over again
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        const nullVersion = () =>
            new ObjectMD()
                .setKey(KEY)
                .setVersionId(VERSION_ID)
                .setIsNull(true)
                .setTags({ mytag: 'mytags-value' })
                .setDataStoreName(LOCATION)
                .setLastModified(STORED_LAST_MODIFIED);
        const master = new ObjectQueueEntry(BUCKET, KEY, nullVersion());
        const version = new ObjectQueueEntry(BUCKET, versionKey, nullVersion());
        // what the first write left behind, as mongo gives it back
        const getObject = sinon.stub(mongoClient, 'getObject').callsFake((b, k, p, l, cb) => {
            const stored = mqp.getAdded().find(a => a.key === `${KEY}${VID_SEP}${p.versionId}`);
            return stored ? cb(null, JSON.parse(JSON.stringify(stored.objVal))) : cb(errors.NoSuchKey);
        });

        async.series([next => processEntry(master, next), next => processEntry(version, next)], err => {
            assert.ifError(err);

            // the null version is requested both times, never the master
            getObject.getCalls().forEach(call => assert.strictEqual(call.args[2].versionId, VERSION_ID));
            const added = mqp.getAdded();
            assert.strictEqual(added.length, 2);
            assert.strictEqual(added[0].key, versionKey);
            assert.strictEqual(added[1].key, versionKey);
            assert.deepStrictEqual(
                JSON.parse(JSON.stringify(added[1].objVal)),
                JSON.parse(JSON.stringify(added[0].objVal)),
            );
            done();
        });
    });

    function storeUnversioned() {
        sinon
            .stub(mongoClient, 'getObject')
            .callsFake((b, k, p, l, cb) =>
                cb(
                    null,
                    new ObjectMD()
                        .setKey(KEY)
                        .setContentMd5('7d793037a0760186574b0282f2f435e7')
                        .setContentType('text/plain')
                        .setUserMetadata({ 'x-amz-meta-colour': 'red' })
                        .setDataStoreName(LOCATION)
                        .setArchive(STORED_ARCHIVE)
                        .setLastModified(STORED_LAST_MODIFIED)
                        .setAmzRestore({ 'ongoing-request': false })._data,
                ),
            );
    }

    it('should take every field of an object rewritten in place', done => {
        storeUnversioned();
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
            .setContentType('application/json')
            .setUserMetadata({ 'x-amz-meta-colour': 'blue' })
            .setDataStoreName(LOCATION)
            .setArchive(REWRITE_ARCHIVE)
            .setLastModified(REWRITE_LAST_MODIFIED);
        const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            // written in place, under the object key alone
            assert.strictEqual(added[0].key, KEY);
            const { objVal } = added[0];
            assert.strictEqual(objVal['content-md5'], '9e107d9d372bb6826bd81d3542a419d6');
            assert.strictEqual(objVal['content-type'], 'application/json');
            assert.strictEqual(objVal['x-amz-meta-colour'], 'blue');
            assert.deepStrictEqual(objVal.archive, REWRITE_ARCHIVE);
            // a restore this site holds describes bytes that are gone
            assert.strictEqual(objVal['x-amz-restore'], undefined);
            assert.deepStrictEqual(objVal.acl, new ObjectMD().getAcl());
            done();
        });
    });

    it('should take a rewrite that kept the same bytes', done => {
        storeUnversioned();
        // a PUT replaces the whole metadata whatever the content does, so the
        // content md5 cannot tell a rewrite from an untouched object
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setContentMd5('7d793037a0760186574b0282f2f435e7')
            .setContentType('application/json')
            .setUserMetadata({ 'x-amz-meta-colour': 'red' })
            .setDataStoreName(LOCATION)
            .setArchive(REWRITE_ARCHIVE)
            .setLastModified(REWRITE_LAST_MODIFIED);
        const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            assert.strictEqual(added[0].objVal['content-type'], 'application/json');
            done();
        });
    });

    it('should take a rewrite stamped with the archive of the object it replaced', done => {
        storeUnversioned();
        // the archival of the overwritten object completed after the
        // overwrite, and stamped its archive onto the new object
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
            .setContentType('application/json')
            .setDataStoreName(LOCATION)
            .setArchive(STORED_ARCHIVE)
            .setLastModified(REWRITE_LAST_MODIFIED);
        const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            assert.strictEqual(added[0].objVal['content-type'], 'application/json');
            done();
        });
    });

    it('should take the null version a suspended bucket rewrites', done => {
        // versioning suspended: the put renews the null master's version id,
        // so nothing is stored under it yet, and the entry is written as a
        // version of its own, the master following it
        sinon.stub(mongoClient, 'getObject').yields(errors.NoSuchKey);
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setIsNull(true)
            .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
            .setDataStoreName(LOCATION)
            .setArchive(REWRITE_ARCHIVE)
            .setLastModified(REWRITE_LAST_MODIFIED);
        const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            assert.strictEqual(added[0].key, `${KEY}${VID_SEP}${VERSION_ID}`);
            assert.strictEqual(added[0].objVal['content-md5'], '9e107d9d372bb6826bd81d3542a419d6');
            done();
        });
    });

    it('should merge an update to an object with no version of its own', done => {
        storeUnversioned();
        // the pipeline strips the restore state, which is this site's own
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setContentMd5('7d793037a0760186574b0282f2f435e7')
            .setContentType('application/octet-stream')
            .setUserMetadata({ 'x-amz-meta-colour': 'red' })
            .setDataStoreName(LOCATION)
            .setArchive(STORED_ARCHIVE)
            .setLastModified(STORED_LAST_MODIFIED)
            .setTags({ mytag: 'mytags-value' });
        const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            const { objVal } = added[0];
            assert.deepStrictEqual(objVal.tags, { mytag: 'mytags-value' });
            assert.deepStrictEqual(objVal['x-amz-restore'], { 'ongoing-request': false });
            // not a field an update brings
            assert.strictEqual(objVal['content-type'], 'text/plain');
            done();
        });
    });

    it('should rewrite a replayed entry for an object with no version of its own as it stands', done => {
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
            .setUserMetadata({ 'x-amz-meta-colour': 'blue' })
            .setDataStoreName(LOCATION)
            .setArchive(STORED_ARCHIVE)
            .setLastModified(STORED_LAST_MODIFIED);
        const entry = new ObjectQueueEntry(BUCKET, KEY, objmd);
        // what the first delivery left behind, as mongo gives it back
        const stored = JSON.parse(
            JSON.stringify({
                ...entry.getValue(),
                acl: new ObjectMD().getAcl(),
            }),
        );
        sinon.stub(mongoClient, 'getObject').callsFake((b, k, p, l, cb) => cb(null, stored));

        processEntry(entry, err => {
            assert.ifError(err);
            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            const { objVal } = added[0];
            for (const field of ['key', 'content-md5', 'x-amz-meta-colour', 'archive', 'last-modified', 'acl']) {
                assert.deepStrictEqual(objVal[field], stored[field], field);
            }
            done();
        });
    });

    it('should keep merging an update to a version of its own', done => {
        // a version is immutable, so an entry for one carries an update and not
        // a rewrite: the stored document still decides what it keeps
        const versionKey = `${KEY}${VID_SEP}${VERSION_ID}`;
        sinon
            .stub(mongoClient, 'getObject')
            .callsFake((b, k, p, l, cb) =>
                cb(
                    null,
                    new ObjectMD()
                        .setKey(KEY)
                        .setVersionId(VERSION_ID)
                        .setUserMetadata({ 'x-amz-meta-colour': 'red' })
                        .setDataStoreName(LOCATION)._data,
                ),
            );
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setVersionId(VERSION_ID)
            .setTags({ mytag: 'mytags-value' })
            .setUserMetadata({ 'x-amz-meta-colour': 'blue' })
            .setDataStoreName(LOCATION);
        const entry = new ObjectQueueEntry(BUCKET, versionKey, objmd);

        processEntry(entry, err => {
            assert.ifError(err);

            const added = mqp.getAdded();
            assert.strictEqual(added.length, 1);
            const { objVal } = added[0];
            assert.deepStrictEqual(objVal.tags, { mytag: 'mytags-value' });
            // not a field an update brings
            assert.strictEqual(objVal['x-amz-meta-colour'], 'red');
            done();
        });
    });
});
