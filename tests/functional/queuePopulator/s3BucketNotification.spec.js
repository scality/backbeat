'use strict';

const assert = require('assert');
const async = require('async');
const sinon = require('sinon');
const zookeeper = require('node-zookeeper-client');

const {
    uniqueName,
    loadSuiteConfig,
    pinSingletonLogSource,
    buildPopulator,
    closePopulator,
    setupDispatcher,
    removeStale,
    openZkClient,
    newS3Client,
    S3Helper,
} = require('./s3BucketNotificationUtils');

const tenantArn = 'arn:scality:bucketnotif::123456789012:destination1';
const globalArn = 'arn:scality:bucketnotif:::destination1';
const raftIds = ['0', '1', '2', '3'];
const pollLimit = 100;

// reads the raft log of the s3c profile
(process.env.PROFILE === 'mongo' ? describe.skip : describe)('S3 bucket notification populator', function suite() {
    this.timeout(120000);

    let config;
    let zkClient;
    let s3Client;
    let s3Helper;
    let qp;
    let zkPath;
    let savedExtensions;

    before(done => {
        config = loadSuiteConfig();
        s3Client = newS3Client(config);
        s3Helper = new S3Helper(s3Client);
        openZkClient(config, (err, client) => {
            zkClient = client;
            done(err);
        });
    });

    after(() => {
        zkClient?.close();
        s3Client?.destroy();
    });

    beforeEach(done => {
        savedExtensions = process.env.BACKBEAT_QUEUEPOPULATOR_EXTENSIONS;
        process.env.BACKBEAT_QUEUEPOPULATOR_EXTENSIONS = 's3BucketNotification';
        pinSingletonLogSource();
        zkPath = `/${uniqueName()}`;
        async.series([
            next => removeStale(zkClient, s3Helper, next),
            next => setupDispatcher(zkClient, zkPath, raftIds, next),
        ], done);
    });

    afterEach(done => {
        sinon.restore();
        if (savedExtensions === undefined) {
            delete process.env.BACKBEAT_QUEUEPOPULATOR_EXTENSIONS;
        } else {
            process.env.BACKBEAT_QUEUEPOPULATOR_EXTENSIONS = savedExtensions;
        }
        async.series([
            next => closePopulator(qp, next),
            next => s3Helper.removeBuckets(next),
            next => zkClient.removeRecur(zkPath, err => {
                if (err) {
                    console.error(`could not remove ${zkPath}: ${err.message}`); // eslint-disable-line no-console
                }
                next();
            }),
        ], () => {
            qp = null;
            done();
        });
    });

    const batch = cb => qp.processLogEntries({
        maxRead: config.queuePopulator.batchMaxRead,
        timeoutMs: config.queuePopulator.batchTimeoutMs,
    }, cb);

    // runs batches until the check passes, bounded
    function runUntil(check, cb, count = 0) {
        if (count >= pollLimit) {
            return cb(new Error('the condition did not become true in time'));
        }
        return batch(err => {
            if (err) {
                return cb(err);
            }
            return setTimeout(() => check((checkErr, passed) => {
                if (checkErr || passed) {
                    return cb(checkErr);
                }
                return runUntil(check, cb, count + 1);
            }), 50);
        });
    }

    // a node that does not exist yet is null, any other error fails the poll
    const nodeData = (path, cb) => zkClient.getData(path, (err, data) => {
        if (err && err.getCode() === zookeeper.Exception.NO_NODE) {
            return cb(null, null);
        }
        if (err) {
            return cb(err);
        }
        return cb(null, JSON.parse(data.toString()));
    });

    it('should copy the tenant rules of a bucket entry under its own path', done => {
        const bucket = uniqueName();
        const rules = [
            { id: 'tenant-rule', queueArn: tenantArn, events: ['s3:ObjectCreated:*'] },
            { id: 'global-rule', queueArn: globalArn, events: ['s3:ObjectCreated:*'] },
        ];
        async.series([
            next => {
                qp = buildPopulator({ config, zkPath, topic: 's3-bucket-notification-auto-0-0' });
                qp.open(next);
            },
            // the readers come after the dispatcher answers and a later batch, and they start
            // after the newest entry, so the bucket is created once they exist
            next => runUntil(callback => callback(null, qp.logReaders.length === raftIds.length), next),
            next => s3Helper.createBucket(bucket, next),
            next => s3Helper.putNotificationRules(bucket, rules, next),
            next => runUntil(callback => nodeData(`${zkPath}/config/${bucket}`,
                (err, data) => callback(err, data !== null)), next),
            next => nodeData(`${zkPath}/config/${bucket}`, (err, data) => {
                assert.ifError(err);
                assert.deepStrictEqual(data.notificationConfiguration.queueConfig.map(rule => rule.id),
                    ['tenant-rule']);
                next();
            }),
        ], err => {
            assert.ifError(err);
            done();
        });
    });
});
