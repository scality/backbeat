'use strict';

const assert = require('assert');
const { promisify } = require('util');

const notificationConfig = require('../../config.notification.json').extensions.notification;
const {
    uniqueName,
    loadSuiteConfig,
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
} = require('./s3BucketNotificationUtils');

const tenantArn = 'arn:scality:bucketnotif::123456789012:destination1';
const globalArn = 'arn:scality:bucketnotif:::destination1';
const tenantRule = { id: 'tenant-rule', queueArn: tenantArn, events: ['s3:ObjectCreated:*'] };
const globalRule = { id: 'global-rule', queueArn: globalArn, events: ['s3:ObjectCreated:*'] };
const raftIds = ['0', '1', '2', '3'];
const sequencerPattern = /^[0-9A-F]{24}$/;
// the log reader of a child runs every second: this covers a message that would be late
const settleMs = 3000;

// reads the raft log of the s3c profile
const describeS3c = process.env.PROFILE === 'mongo' ? describe.skip : describe;

describeS3c('S3 bucket notification populator process', function suite() {
    this.timeout(180000);

    let config;
    let zkClient;
    let s3Client;
    let s3Helper;
    // what the test made, recorded before it is created so that cleanup finds it
    let children;
    let consumers;
    let zkPaths;

    const createBucket = promisify((name, cb) => s3Helper.createBucket(name, cb));
    const putRules = promisify((bucket, rules, cb) => s3Helper.putNotificationRules(bucket, rules, cb));
    const putObject = (bucket, key) => s3Helper.putObject(bucket, key);

    // makes the dispatcher nodes and starts a child that loads the given extension blocks
    async function startChild({ extensions, blocks, provisions = raftIds }) {
        const zkPath = `/${uniqueName()}`;
        zkPaths.push(zkPath);
        await promisify(setupDispatcher)(zkClient, zkPath, provisions);
        const probePort = await freePort();
        const child = startPopulatorProcess({ extensions, blocks, zkPath, probePort });
        children.push(child);
        await waitForReady(child, probePort);
        return { child, zkPath, probePort };
    }

    async function watchTopic(topic, buckets) {
        await createTopic(config, topic);
        return consumeTopic(config, topic, buckets, consumers);
    }

    // a populator that ended cannot publish: the wait fails at once, with its last log lines
    const waitForMessages = (messages, count) => waitFor(() => {
        children.forEach(assertRunning);
        return messages.length >= count;
    }, `${count} messages`);

    before(async () => {
        config = loadSuiteConfig();
        s3Client = newS3Client(config);
        s3Helper = new S3Helper(s3Client);
        zkClient = await promisify(openZkClient)(config);
    });

    after(() => {
        zkClient?.close();
        s3Client?.destroy();
    });

    beforeEach(async () => {
        children = [];
        consumers = [];
        zkPaths = [];
        await promisify(removeStale)(zkClient, s3Helper);
        await removeStaleTopics(config);
        removeStaleConfigs();
    });

    afterEach(async () => {
        // a failed step is logged and the next one runs
        const attempt = async (what, step) => {
            try {
                await step();
            } catch (err) {
                console.error(`could not ${what}: ${err.message}`); // eslint-disable-line no-console
            }
        };
        for (const child of children) {
            await attempt('stop a child', () => stopPopulatorProcess(child));
        }
        for (const consumer of consumers) {
            await attempt('close a consumer', () => consumer());
        }
        await attempt('remove the buckets', () => promisify(s3Helper.removeBuckets).bind(s3Helper)());
        for (const zkPath of zkPaths) {
            await attempt('remove a ZooKeeper tree', () => promisify(zkClient.removeRecur).bind(zkClient)(zkPath));
        }
        await attempt('remove the topics', () => removeStaleTopics(config));
    });

    it('should publish one message for each event that matches a tenant rule', async () => {
        const bucket = uniqueName();
        const topic = uniqueName();
        const messages = await watchTopic(topic, [bucket]);
        const { child, zkPath, probePort } = await startChild({
            extensions: ['s3BucketNotification'],
            blocks: { s3BucketNotification: { topic } },
        });
        await waitForReaders(child, raftIds);
        await createBucket(bucket);
        await putRules(bucket, [tenantRule]);
        await waitForRuleCopy(zkClient, zkPath, bucket, [tenantRule.id], child);

        for (let i = 0; i < 3; i++) {
            await putObject(bucket, 'object');
        }
        await waitForMessages(messages, 3);
        await sleep(settleMs);

        assert.strictEqual(messages.length, 3);
        messages.forEach(({ value }) => {
            assert.strictEqual(value.destinationArn, tenantArn);
            assert.strictEqual(value.configurationId, tenantRule.id);
            assert.match(value.sequencer, sequencerPattern);
        });
        const sequencers = messages.map(({ value }) => value.sequencer);
        assert.deepStrictEqual(sequencers, [...sequencers].sort());
        assert.strictEqual(new Set(sequencers).size, 3, `two writes share a sequencer: ${sequencers}`);
        const metrics = await readMetrics(probePort);
        assert.match(metrics, /^s3_bucket_notification_populator_events_total [1-9]\d*$/m);
        assert.match(metrics, /^s3_bucket_notification_populator_published_total 3$/m);
    });

    it('should give one write the same sequencer in two populators', async () => {
        const bucket = uniqueName();
        const topics = [uniqueName(), uniqueName()];
        const watched = [];
        const started = [];
        for (const topic of topics) {
            watched.push(await watchTopic(topic, [bucket]));
            started.push(await startChild({
                extensions: ['s3BucketNotification'],
                blocks: { s3BucketNotification: { topic } },
            }));
        }
        for (const { child } of started) {
            await waitForReaders(child, raftIds);
        }
        await createBucket(bucket);
        await putRules(bucket, [tenantRule]);
        for (const { child, zkPath } of started) {
            await waitForRuleCopy(zkClient, zkPath, bucket, [tenantRule.id], child);
        }

        await putObject(bucket, 'object');
        await Promise.all(watched.map(messages => waitForMessages(messages, 1)));
        await sleep(settleMs);

        watched.forEach(messages => assert.strictEqual(messages.length, 1));
        const [first, second] = watched.map(messages => messages[0].value.sequencer);
        assert.match(first, sequencerPattern);
        assert.strictEqual(first, second);
    });

    it('should idle with no provision', async () => {
        const topic = uniqueName();
        await createTopic(config, topic);
        const { child, zkPath, probePort } = await startChild({
            extensions: ['s3BucketNotification'],
            blocks: { s3BucketNotification: { topic } },
            provisions: [],
        });

        // three ticks of the one-second cron rule
        await sleep(settleMs + 500);

        assert.strictEqual(child.exitCode, null, `the process ended: ${child.logLines.slice(-5).join('\n')}`);
        assert.strictEqual(child.signalCode, null);
        await waitForReady(child, probePort);
        assert.strictEqual(await nodeExists(zkClient, `${zkPath}/logState`), false,
            'the process wrote log state with no provision');
    });

    it('should run beside the legacy populator', async () => {
        const bucket = uniqueName();
        const topic = uniqueName();
        const legacyTopic = uniqueName();
        const legacyBlock = JSON.parse(JSON.stringify(notificationConfig));
        legacyBlock.topic = uniqueName();
        legacyBlock.destinations.forEach(destination => {
            // eslint-disable-next-line no-param-reassign
            destination.internalTopic = destination.resource === 'destination1' ? legacyTopic : uniqueName();
        });
        // the topic that the test reads is made by watchTopic
        const legacyTopics = [legacyBlock.topic, ...legacyBlock.destinations.map(d => d.internalTopic)];
        for (const name of legacyTopics.filter(name => name !== legacyTopic)) {
            await createTopic(config, name);
        }
        const tenantMessages = await watchTopic(topic, [bucket]);
        const legacyMessages = await watchTopic(legacyTopic, [bucket]);
        const tenant = await startChild({
            extensions: ['s3BucketNotification'],
            blocks: { s3BucketNotification: { topic } },
        });
        const legacy = await startChild({
            extensions: ['notification'],
            blocks: { notification: legacyBlock },
        });
        await waitForReaders(tenant.child, raftIds);
        await waitForReaders(legacy.child, raftIds);
        await createBucket(bucket);
        await putRules(bucket, [tenantRule, globalRule]);
        // the legacy copy keeps every rule, the tenant copy only its own
        await waitForRuleCopy(zkClient, tenant.zkPath, bucket, [tenantRule.id], tenant.child);
        await waitForRuleCopy(zkClient, legacy.zkPath, bucket, [tenantRule.id, globalRule.id], legacy.child);

        await putObject(bucket, 'object');
        await waitForMessages(tenantMessages, 1);
        await waitForMessages(legacyMessages, 1);
        await sleep(settleMs);

        assert.strictEqual(tenantMessages.length, 1);
        assert.strictEqual(tenantMessages[0].value.destinationArn, tenantArn);
        assert.strictEqual(legacyMessages.length, 1);
        for (const { zkPath } of [tenant, legacy]) {
            for (const raftId of raftIds) {
                assert.strictEqual(
                    await nodeExists(zkClient, `${zkPath}/logState/raft_${raftId}/logOffset`), true);
            }
        }
    });
});
