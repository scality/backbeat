'use strict';

const async = require('async');
const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const net = require('net');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');
const { promisify } = require('util');
const kafka = require('node-rdkafka');
const sinon = require('sinon');
const zookeeper = require('node-zookeeper-client');
const {
    S3Client,
    CreateBucketCommand,
    PutObjectCommand,
    ListBucketsCommand,
    ListObjectsCommand,
    DeleteObjectCommand,
    DeleteBucketCommand,
    PutBucketNotificationConfigurationCommand,
} = require('@aws-sdk/client-s3');

const { DEFAULT_METRICS_ROUTE, DEFAULT_READY_ROUTE } =
    require('@scality/arsenal').network.probe.ProbeServer;
const BackbeatConsumer = require('../../../lib/BackbeatConsumer');
const ProvisionDispatcher = require('../../../lib/provisioning/ProvisionDispatcher');
const QueuePopulator = require('../../../lib/queuePopulator/QueuePopulator');
const ZookeeperManager = require('../../../lib/clients/ZookeeperManager');

const suiteConfigFile = 'tests/functional/queuePopulator/config/s3c-config.json';

// the name of every resource that these tests create starts with it, so a
// run that crashed leaves nothing that the next run cannot find and remove
const testPrefix = 's3bn-ft-';
const closeTimeoutMs = 10000;
const waitLimitMs = 60000;
const waitStepMs = 100;
const killTimeoutMs = 10000;
const kafkaTimeoutMs = 10000;
const httpTimeoutMs = 5000;
const readerReadyMessage = 'log reader is ready to populate backbeat queue(s)';
// children that run now: a run that stops before its cleanup must not leave them reading the log
const liveChildren = new Set();
function killLiveChildren() {
    liveChildren.forEach(child => {
        try {
            process.kill(-child.pid, 'SIGKILL');
        } catch {
            // the group is gone already
        }
    });
}
// a run that ends on a signal does not emit exit, and a listener keeps the signal from ending
// the run, so the listener sends the signal again
process.once('exit', killLiveChildren);
['SIGINT', 'SIGTERM'].forEach(signal => process.once(signal, () => {
    killLiveChildren();
    process.kill(process.pid, signal);
}));
const repositoryRoot = path.join(__dirname, '../../..');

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

    async putObject(bucket, key) {
        // an empty body: the CloudServer of the queue-populator job has no data server to take a body
        await this.s3.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: Buffer.alloc(0) }));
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
            // one delete for each object: CloudServer 9.0.19 refuses a multi-object delete with no
            // Content-MD5, which this client does not send
            .then(data => Promise.all((data.Contents || []).map(c =>
                this.s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: c.Key })))))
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

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/**
 * Polls until the check returns a truthy value, bounded.
 *
 * @param {function} check - sync or async function that tells whether the wait is over
 * @param {string} what - what the wait is for, named in the error
 * @param {number} [limitMs] - bound of the wait
 * @returns {Promise<undefined>} resolves when the check passes, rejects at the bound
 */
async function waitFor(check, what, limitMs = waitLimitMs) {
    const deadline = Date.now() + limitMs;
    while (!(await check())) {
        if (Date.now() > deadline) {
            throw new Error(`timed out waiting for ${what}`);
        }
        await sleep(waitStepMs);
    }
}

/**
 * Asks the system for a free port: listen on port 0, read it, close. Each
 * child process gets its own probe port, so two never share one.
 *
 * @returns {Promise<number>} a port that was free a moment ago
 */
function freePort() {
    return new Promise((resolve, reject) => {
        const server = net.createServer();
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            const { port } = server.address();
            server.close(err => (err ? reject(err) : resolve(port)));
        });
    });
}

/**
 * Starts `bin/queuePopulator.js` as its own process, with one extension, on its
 * own ZooKeeper path and probe port. The config is a copy of the suite file
 * with the given extension blocks added. The replication and lifecycle blocks
 * stay in it, because every populator process reads them at load.
 *
 * The process runs through ts-node, because the source tree has TypeScript
 * modules and no build. It starts in its own process group, so that a signal
 * reaches node and not a wrapper.
 *
 * @param {Object} params - the process
 * @param {string[]} params.extensions - names of the extensions that the process loads
 * @param {Object} params.blocks - extension blocks to add, by extension name
 * @param {string} params.zkPath - ZooKeeper path of the populator
 * @param {number} params.probePort - port of the probe server
 * @returns {ChildProcess} the child, with `configDir` and `logLines` added
 */
function startPopulatorProcess({ extensions, blocks, zkPath, probePort }) {
    const config = JSON.parse(fs.readFileSync(path.join(repositoryRoot, suiteConfigFile), 'utf8'));
    config.queuePopulator.zookeeperPath = zkPath;
    config.queuePopulator.probeServer = { bindAddress: '127.0.0.1', port: probePort };
    config.queuePopulator.cronRule = '* * * * * *';
    Object.assign(config.extensions, blocks);
    const configDir = fs.mkdtempSync(path.join(os.tmpdir(), testPrefix));
    const configFile = path.join(configDir, 'config.json');
    fs.writeFileSync(configFile, JSON.stringify(config));
    const child = spawn(process.execPath,
        ['-r', 'ts-node/register/transpile-only', 'bin/queuePopulator.js'], {
            cwd: repositoryRoot,
            detached: true,
            env: {
                ...process.env,
                BACKBEAT_CONFIG_FILE: configFile,
                BACKBEAT_QUEUEPOPULATOR_EXTENSIONS: extensions.join(','),
            },
        });
    child.configDir = configDir;
    liveChildren.add(child);
    child.logLines = [];
    let pending = '';
    child.stdout.on('data', chunk => {
        const lines = `${pending}${chunk}`.split('\n');
        pending = lines.pop();
        child.logLines.push(...lines);
    });
    // the output of a child that fails to start is the only trace of the reason
    child.stderr.on('data', chunk => child.logLines.push(String(chunk)));
    child.exited = new Promise(resolve => {
        child.once('exit', (code, signal) => {
            liveChildren.delete(child);
            resolve({ code, signal });
        });
        // a child that could not spawn never exits, so cleanup must not wait for it
        child.once('error', err => {
            child.logLines.push(String(err));
            resolve({ code: null, signal: null });
        });
    });
    return child;
}

/**
 * Stops a child: SIGTERM to its process group, SIGKILL after a bound, then
 * removes its temporary config. A child that already exited is left alone.
 *
 * @param {ChildProcess} child - the child that startPopulatorProcess made
 * @returns {Promise<undefined>} resolves when the child is gone
 */
async function stopPopulatorProcess(child) {
    if (!child) {
        return;
    }
    const signalGroup = signal => {
        try {
            process.kill(-child.pid, signal);
        } catch (err) {
            if (err.code !== 'ESRCH') {
                console.error(`could not signal the child: ${err.message}`); // eslint-disable-line no-console
            }
        }
    };
    if (child.exitCode === null && child.signalCode === null) {
        signalGroup('SIGTERM');
        const timer = setTimeout(() => signalGroup('SIGKILL'), killTimeoutMs);
        await child.exited;
        clearTimeout(timer);
    }
    fs.rmSync(child.configDir, { recursive: true, force: true });
}

function httpGet(port, route) {
    return new Promise((resolve, reject) => {
        const req = http.get({ host: '127.0.0.1', port, path: route }, res => {
            let body = '';
            res.setEncoding('utf8');
            res.on('data', chunk => { body += chunk; });
            res.on('end', () => resolve({ statusCode: res.statusCode, body }));
        });
        req.setTimeout(httpTimeoutMs, () => req.destroy(new Error(`no answer on ${route}`)));
        req.once('error', reject);
    });
}

/**
 * Reads the metrics route of a populator process.
 *
 * @param {number} probePort - port of the probe server
 * @returns {Promise<string>} the metrics text
 */
async function readMetrics(probePort) {
    return (await httpGet(probePort, DEFAULT_METRICS_ROUTE)).body;
}

/**
 * Throws when the child ended, with its last log lines. A populator exits on a
 * read error of the log, so a wait that does not look at the child reports a
 * timeout where the child had already ended.
 *
 * @param {ChildProcess} child - the child
 * @returns {undefined}
 */
function assertRunning(child) {
    if (child.exitCode !== null || child.signalCode !== null) {
        throw new Error(`the process ended (${child.exitCode ?? child.signalCode}): ` +
            `${child.logLines.slice(-5).join('\n')}`);
    }
}

/**
 * Polls the readiness route until it answers 200. The route does not prove
 * that the log readers exist: see waitForReaders.
 *
 * @param {ChildProcess} child - the child, which must stay up
 * @param {number} probePort - port of the probe server
 * @returns {Promise<undefined>} resolves when the route answers
 */
function waitForReady(child, probePort) {
    return waitFor(async () => {
        assertRunning(child);
        try {
            return (await httpGet(probePort, DEFAULT_READY_ROUTE)).statusCode === 200;
        } catch {
            return false;
        }
    }, 'the readiness route');
}

/**
 * Waits until the child printed the line of a ready log reader for each raft
 * id. The reader prints it after it read its start offset, and it starts after
 * the newest entry of the log: a rule written before that is never read. The
 * `logOffset` node cannot tell, because it exists before the offset is read.
 *
 * @param {ChildProcess} child - the child
 * @param {string[]} raftIds - raft ids that the child serves
 * @returns {Promise<undefined>} resolves when every reader is ready
 */
function waitForReaders(child, raftIds) {
    const readyIds = () => new Set(child.logLines.flatMap(line => {
        if (!line.includes(readerReadyMessage)) {
            return [];
        }
        try {
            return [String(JSON.parse(line).logSource.raftId)];
        } catch {
            return [];
        }
    }));
    return waitFor(() => {
        assertRunning(child);
        const ready = readyIds();
        return raftIds.every(id => ready.has(String(id)));
    }, `the log readers ${raftIds.join(',')}`);
}

function removeStaleConfigs() {
    fs.readdirSync(os.tmpdir())
        .filter(name => name.startsWith(testPrefix))
        .forEach(name => fs.rmSync(path.join(os.tmpdir(), name), { recursive: true, force: true }));
}

async function readNode(zkClient, nodePath) {
    try {
        const data = await promisify(zkClient.getData).bind(zkClient)(nodePath);
        // a node that was just made holds no data until the populator writes it
        return data ? JSON.parse(data.toString()) : null;
    } catch (err) {
        if (err.getCode?.() === zookeeper.Exception.NO_NODE) {
            return null;
        }
        throw err;
    }
}

/**
 * Polls the rule copy of a bucket under a ZooKeeper path until it holds
 * exactly the expected rules.
 *
 * @param {ZookeeperManager} zkClient - client on the root of the suite
 * @param {string} zkPath - ZooKeeper path of the populator
 * @param {string} bucket - bucket name
 * @param {string[]} expected - ids of the rules that the copy must hold
 * @param {ChildProcess} child - the populator that writes the copy, which must stay up
 * @returns {Promise<undefined>} resolves when the copy holds them
 */
function waitForRuleCopy(zkClient, zkPath, bucket, expected, child) {
    return waitFor(async () => {
        assertRunning(child);
        const data = await readNode(zkClient, `${zkPath}/config/${bucket}`);
        const ids = data?.notificationConfiguration?.queueConfig?.map(rule => rule.id);
        return JSON.stringify(ids) === JSON.stringify(expected);
    }, `the rule copy of ${bucket} under ${zkPath}`);
}

/**
 * @param {ZookeeperManager} zkClient - client on the root of the suite
 * @param {string} nodePath - path under the root of the suite
 * @returns {Promise<boolean>} true when the node exists
 */
async function nodeExists(zkClient, nodePath) {
    return !!(await promisify(zkClient.exists).bind(zkClient)(nodePath));
}

function newAdminClient(config) {
    const admin = kafka.AdminClient.create({
        'client.id': `${testPrefix}admin`,
        'metadata.broker.list': config.kafka.hosts,
    });
    return admin;
}

/**
 * Makes a topic with one partition, so that the order of the messages of a
 * key is the order of the topic.
 *
 * @param {Config} config - the suite configuration
 * @param {string} topic - topic name
 * @returns {Promise<undefined>} resolves when the topic exists
 */
async function createTopic(config, topic) {
    const admin = newAdminClient(config);
    try {
        await promisify(admin.createTopic).bind(admin)({
            topic,
            num_partitions: 1, // eslint-disable-line camelcase
            replication_factor: 1, // eslint-disable-line camelcase
        }, kafkaTimeoutMs);
    } finally {
        admin.disconnect();
    }
}

/**
 * Deletes the topics whose name starts with the prefix, for what a crashed
 * run left. A failed delete is logged and the next one runs.
 *
 * @param {Config} config - the suite configuration
 * @returns {Promise<undefined>} resolves when the pass is over
 */
async function removeStaleTopics(config) {
    const producer = new kafka.Producer({
        'client.id': `${testPrefix}lister`,
        'metadata.broker.list': config.kafka.hosts,
    });
    await promisify(producer.connect).bind(producer)({ timeout: kafkaTimeoutMs });
    let topics;
    try {
        const metadata = await promisify(producer.getMetadata).bind(producer)({ timeout: kafkaTimeoutMs });
        topics = metadata.topics.map(topic => topic.name).filter(name => name.startsWith(testPrefix));
    } finally {
        producer.disconnect();
    }
    const admin = newAdminClient(config);
    try {
        for (const topic of topics) {
            try {
                await promisify(admin.deleteTopic).bind(admin)(topic, kafkaTimeoutMs);
            } catch (err) {
                console.error(`could not remove the topic ${topic}: ${err.message}`); // eslint-disable-line no-console
            }
        }
    } finally {
        admin.disconnect();
    }
}

/**
 * Reads a topic from its start with an own consumer group. It keeps the
 * messages of the given buckets only, so a write of another run on the same
 * log never counts.
 *
 * @param {Config} config - the suite configuration
 * @param {string} topic - topic name
 * @param {string[]} buckets - names of the buckets of the test
 * @param {function[]} closers - receives the close function before the wait, so that cleanup
 * finds a consumer that never got ready
 * @returns {Promise<Object[]>} the parsed messages (`value`), growing as they arrive
 */
async function consumeTopic(config, topic, buckets, closers) {
    const messages = [];
    const consumer = new BackbeatConsumer({
        kafka: { hosts: config.kafka.hosts },
        topic,
        groupId: uniqueName(`${testPrefix}group-`),
        fromOffset: 'earliest',
        concurrency: 1,
        queueProcessor: (message, done) => {
            const value = JSON.parse(message.value.toString());
            if (buckets.includes(value.bucket)) {
                messages.push({ value });
            }
            done();
        },
    });
    closers.push(() => promisify(consumer.close).bind(consumer)());
    await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`timed out waiting for the consumer of ${topic}`)),
            kafkaTimeoutMs);
        consumer.once('ready', () => {
            clearTimeout(timer);
            resolve();
        });
        // one listener for the whole life of the consumer: librdkafka retries a transport error,
        // and an error event with no listener would end the run
        consumer.on('error', err => {
            console.error(`consumer of ${topic}: ${err.message}`); // eslint-disable-line no-console
            clearTimeout(timer);
            reject(err);
        });
    });
    consumer.subscribe();
    return messages;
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
    sleep,
    waitFor,
    freePort,
    startPopulatorProcess,
    stopPopulatorProcess,
    readMetrics,
    waitForReady,
    waitForReaders,
    waitForRuleCopy,
    assertRunning,
    nodeExists,
    createTopic,
    removeStaleTopics,
    removeStaleConfigs,
    consumeTopic,
};
