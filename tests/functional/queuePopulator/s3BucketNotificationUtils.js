'use strict';

const async = require('async');
const crypto = require('crypto');
const sinon = require('sinon');
const {
    S3Client,
    CreateBucketCommand,
    ListBucketsCommand,
    ListObjectsCommand,
    DeleteObjectsCommand,
    DeleteBucketCommand,
    PutBucketNotificationConfigurationCommand,
} = require('@aws-sdk/client-s3');

const ProvisionDispatcher = require('../../../lib/provisioning/ProvisionDispatcher');
const QueuePopulator = require('../../../lib/queuePopulator/QueuePopulator');
const ZookeeperManager = require('../../../lib/clients/ZookeeperManager');

const suiteConfigFile = 'tests/functional/queuePopulator/config/s3c-config.json';

// the name of every resource that these tests create starts with it, so a
// run that crashed leaves nothing that the next run cannot find and remove
const testPrefix = 's3bn-ft-';
const closeTimeoutMs = 10000;

function uniqueName(prefix = testPrefix) {
    return `${prefix}${crypto.randomBytes(4).toString('hex')}`;
}

/**
 * Builds a new Config from the file of the suite. It does not depend on which
 * file loaded the singleton first, and it leaves the environment as it was.
 *
 * @returns {Config} the loaded configuration
 */
function loadSuiteConfig() {
    const { Config } = require('../../../lib/Config');
    const saved = process.env.BACKBEAT_CONFIG_FILE;
    process.env.BACKBEAT_CONFIG_FILE = suiteConfigFile;
    try {
        return new Config();
    } finally {
        if (saved === undefined) {
            delete process.env.BACKBEAT_CONFIG_FILE;
        } else {
            process.env.BACKBEAT_CONFIG_FILE = saved;
        }
    }
}

/**
 * The log readers read the log source of the Config singleton, which may come
 * from the default file. The stub is removed by `sinon.restore()`, so each
 * test pins it again.
 *
 * @returns {undefined}
 */
function pinSingletonLogSource() {
    const singleton = require('../../../lib/Config');
    sinon.stub(singleton, 'queuePopulator').value({ ...singleton.queuePopulator, logSource: 'bucketd' });
}

/**
 * @param {Object} params - the populator
 * @param {Config} params.config - the suite configuration
 * @param {string} params.zkPath - ZooKeeper path of the populator
 * @param {string} params.topic - topic of the extension
 * @returns {QueuePopulator} a populator that runs only the extension
 */
function buildPopulator({ config, zkPath, topic }) {
    const qpConfig = { ...config.queuePopulator, zookeeperPath: zkPath };
    const extConfigs = { s3BucketNotification: { topic } };
    return new QueuePopulator(config.zookeeper, config.kafka, qpConfig, config.internalHttps,
        config.metrics, config.redis, config.vaultAdmin, extConfigs);
}

function closeClient(client) {
    try {
        client?.close();
    } catch (err) {
        console.error(`could not close a client: ${err.message}`); // eslint-disable-line no-console
    }
}

/**
 * Closes the populator, then the ZooKeeper clients that its close leaves open.
 * The wait is bounded, so a close that hangs does not stop the run. A failed
 * step is logged and the next one runs.
 *
 * @param {QueuePopulator} qp - the populator
 * @param {function} cb - callback
 * @returns {undefined}
 */
function closePopulator(qp, cb) {
    if (!qp) {
        return cb();
    }
    let finished = false;
    const finish = () => {
        if (finished) {
            return undefined;
        }
        finished = true;
        clearTimeout(timer);
        closeClient(qp.zkClient);
        closeClient(qp.raftIdDispatcher?._client);
        return cb();
    };
    const timer = setTimeout(finish, closeTimeoutMs);
    return qp.close(err => {
        if (err) {
            console.error(`could not close the populator: ${err.message}`); // eslint-disable-line no-console
        }
        finish();
    });
}

/**
 * Makes the ZooKeeper nodes of the provision dispatcher of a populator, with
 * the given provisions. The dispatcher opens its own client with no options,
 * so the chroot must exist first.
 *
 * @param {ZookeeperManager} zkClient - client on the root of the suite
 * @param {string} zkPath - ZooKeeper path of the populator
 * @param {string[]} raftIds - provisions to add
 * @param {function} cb - callback
 * @returns {undefined}
 */
function setupDispatcher(zkClient, zkPath, raftIds, cb) {
    const config = loadSuiteConfig();
    const dispatcherPath = `${zkPath}/raft-id-dispatcher`;
    const dispatcher = new ProvisionDispatcher({
        connectionString: `${config.zookeeper.connectionString}${dispatcherPath}`,
    });
    async.series([
        next => zkClient.mkdirp(dispatcherPath, next),
        next => dispatcher.addProvisions(raftIds, next),
    ], err => {
        // unsubscribe does not close the client of the dispatcher
        closeClient(dispatcher._client);
        cb(err);
    });
}

/**
 * Removes what an earlier run left: the ZooKeeper trees and the buckets whose
 * name starts with the prefix. A failed step is logged and the next one runs.
 *
 * @param {ZookeeperManager} zkClient - client on the root of the suite
 * @param {S3Helper} s3 - the S3 helper
 * @param {function} cb - callback
 * @returns {undefined}
 */
function removeStale(zkClient, s3, cb) {
    async.series([
        next => zkClient.getChildren('/', (err, children) => {
            if (err) {
                console.error(`could not list the test paths: ${err.message}`); // eslint-disable-line no-console
                return next();
            }
            return async.eachSeries(children.filter(name => name.startsWith(testPrefix)),
                (name, done) => zkClient.removeRecur(`/${name}`, removeErr => {
                    if (removeErr) {
                        // eslint-disable-next-line no-console
                        console.error(`could not remove ${name}: ${removeErr.message}`);
                    }
                    done();
                }), next);
        }),
        next => s3.removeBucketsWithPrefix(testPrefix, next),
    ], () => cb());
}

/**
 * Opens a client on the root of the suite, `/backbeat`.
 *
 * @param {Config} config - the suite configuration
 * @param {function} cb - callback with the client
 * @returns {undefined}
 */
function openZkClient(config, cb) {
    const client = new ZookeeperManager(config.zookeeper.connectionString,
        { autoCreateNamespace: config.zookeeper.autoCreateNamespace }, console);
    client.once('error', cb);
    client.once('ready', () => {
        client.removeAllListeners('error');
        cb(null, client);
    });
}

// An intentional copy of the helper of queuePopulator.spec.js, which does not
// export it, with only the methods that these tests use. A shared module would
// change that older file, so it goes to a separate change.
class S3Helper {
    constructor(client) {
        this.s3 = client;
        this.buckets = [];
    }

    createBucket(name, cb) {
        // recorded before the call, so cleanup also finds a bucket whose create got no answer
        this.buckets.push(name);
        this.s3.send(new CreateBucketCommand({ Bucket: name }))
            .then(() => cb())
            .catch(err => cb(err));
    }

    putNotificationRules(bucket, rules, cb) {
        const command = new PutBucketNotificationConfigurationCommand({
            Bucket: bucket,
            NotificationConfiguration: {
                QueueConfigurations: rules.map(rule => ({
                    Id: rule.id,
                    QueueArn: rule.queueArn,
                    Events: rule.events,
                })),
            },
        });
        this.s3.send(command)
            .then(() => cb())
            .catch(err => cb(err));
    }

    emptyAndDeleteBucket(bucket, cb) {
        this.s3.send(new ListObjectsCommand({ Bucket: bucket }))
            .then(data => {
                const list = (data.Contents || []).map(c => ({ Key: c.Key }));
                if (list.length === 0) {
                    return null;
                }
                return this.s3.send(new DeleteObjectsCommand({ Bucket: bucket, Delete: { Objects: list } }));
            })
            .then(() => this.s3.send(new DeleteBucketCommand({ Bucket: bucket })))
            .then(() => cb())
            .catch(err => cb(err));
    }

    removeBuckets(cb) {
        async.eachSeries(this.buckets, (bucket, done) => this.emptyAndDeleteBucket(bucket, err => {
            if (err && err.name !== 'NoSuchBucket') {
                console.error(`could not remove bucket ${bucket}: ${err.message}`); // eslint-disable-line no-console
            }
            done();
        }), () => {
            this.buckets = [];
            cb();
        });
    }

    removeBucketsWithPrefix(prefix, cb) {
        this.s3.send(new ListBucketsCommand({}))
            .then(data => {
                this.buckets = (data.Buckets || []).map(b => b.Name).filter(name => name.startsWith(prefix));
                this.removeBuckets(cb);
            })
            .catch(err => {
                console.error(`could not list the buckets: ${err.message}`); // eslint-disable-line no-console
                cb();
            });
    }
}

function newS3Client(config) {
    return new S3Client({
        endpoint: `http://${config.s3.host}:${config.s3.port}`,
        forcePathStyle: true,
        region: 'us-east-1',
        credentials: { accessKeyId: 'accessKey1', secretAccessKey: 'verySecretKey1' },
    });
}

module.exports = {
    testPrefix,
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
};
