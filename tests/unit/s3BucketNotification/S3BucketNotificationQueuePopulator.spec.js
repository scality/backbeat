'use strict';

const assert = require('assert');
const sinon = require('sinon');

const QueuePopulatorExtension = require('../../../lib/queuePopulator/QueuePopulatorExtension');
const {
    setupEnv, restoreEnv, buildConfig, stubConfigFile, newZkClient, buildRule, buildBucketdBucketEntry,
    buildObjectEntry, tenantArn, globalArn,
} = require('./utils');

const { mpuBucketPrefix } = require('@scality/arsenal').constants;
const { ZenkoMetrics } = require('@scality/arsenal').metrics;

const startupLine = 's3BucketNotification switch is on';
const eventsRead = 's3_bucket_notification_populator_events_total';
const eventsPublished = 's3_bucket_notification_populator_published_total';

// the registry is shared, so a test compares a value with its own start
const valueOf = async name => (await ZenkoMetrics.getMetric(name).get()).values[0].value;
const readCounters = async () => ({ read: await valueOf(eventsRead), published: await valueOf(eventsPublished) });

function buildLogger() {
    return { info: sinon.spy(), error: sinon.spy(), debug: sinon.spy(), warn: sinon.spy(), trace: sinon.spy() };
}

describe('S3BucketNotificationQueuePopulator', () => {
    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        sinon.restore();
        restoreEnv();
    });

    describe('startup line', () => {
        let PopulatorClass;

        // loaded here, so that a load failure fails only the tests that need it
        before(() => {
            PopulatorClass = require('../../../extensions/s3BucketNotification')
                .queuePopulatorExtension();
        });

        it('should log the switch source once', () => {
            const config = buildConfig({ block: {} });
            stubConfigFile(config);
            const logger = buildLogger();
            new PopulatorClass({ config: {}, logger, zkClient: null });
            const calls = logger.info.getCalls().filter(call => call.args[0] === startupLine);
            assert.strictEqual(calls.length, 1);
            assert.deepStrictEqual(calls[0].args[1], { source: 'config file' });
        });
    });

    describe('rule copy', () => {
        const pollMs = 10;
        const pollLimit = 200;
        let PopulatorClass;
        let zk;
        let zkClient;
        let ext;
        let logger;

        before(() => {
            PopulatorClass = require('../../../extensions/s3BucketNotification')
                .queuePopulatorExtension();
        });

        // waits until the check passes, so a test sees the ZooKeeper write that follows a change
        async function waitFor(check) {
            for (let i = 0; i < pollLimit; i++) {
                if (await check()) {
                    return;
                }
                await new Promise(resolve => setTimeout(resolve, pollMs));
            }
            assert.fail('the condition did not become true in time');
        }

        const nodeData = bucket => new Promise(resolve => {
            zkClient.getData(`/config/${bucket}`, (err, data) => resolve(err ? null : JSON.parse(data.toString())));
        });
        const hasPath = path => new Promise(resolve => {
            zkClient.exists(path, (err, stat) => resolve(!err && !!stat));
        });
        const hasNode = bucket => hasPath(`/config/${bucket}`);
        const setup = () => new Promise((resolve, reject) => {
            ext.setupZookeeper(err => (err ? reject(err) : resolve()));
        });
        const filter = entry => new Promise((resolve, reject) => {
            ext.filterAsync(entry, err => (err ? reject(err) : resolve()));
        });
        const bucketEntry = (bucket, queueConfig, type) => buildBucketdBucketEntry({
            bucket,
            rules: queueConfig === undefined ? undefined : { queueConfig },
            type,
        });
        const stored = (bucket, queueConfig) => ({
            bucket,
            notificationConfiguration: { queueConfig },
        });

        beforeEach(() => {
            // a fresh server and client for each test, with nothing left by an earlier one
            ({ zk, client: zkClient } = newZkClient());
            zk._resetState();
            stubConfigFile(buildConfig({ block: {} }));
            logger = buildLogger();
            ext = new PopulatorClass({ config: {}, logger, zkClient });
        });

        afterEach(() => {
            zk._resetState();
            zkClient = null;
            ext = null;
        });

        it('should build the rule copy on the client that it gets', async () => {
            sinon.spy(QueuePopulatorExtension.prototype, 'setupZookeeper');
            await setup();
            sinon.assert.notCalled(QueuePopulatorExtension.prototype.setupZookeeper);
            assert.strictEqual(ext.zkClient, undefined);
            assert.strictEqual(await hasPath('/config'), true);
        });

        it('should load the rules that exist before setup', async () => {
            const value = stored('b1', [buildRule()]);
            const done = (resolve, reject) => err => (err ? reject(err) : resolve());
            await new Promise((resolve, reject) => zkClient.mkdirp('/config/b1', done(resolve, reject)));
            await new Promise((resolve, reject) => zkClient.setData('/config/b1', Buffer.from(JSON.stringify(value)),
                done(resolve, reject)));
            await setup();
            assert.deepStrictEqual(ext._ruleStore.getConfig('b1'), value);
        });

        it('should pass a setup error to its callback', done => {
            const failure = new Error('exists failed');
            sinon.stub(zkClient, 'exists').callsFake((path, ...args) => args[args.length - 1](failure));
            ext.setupZookeeper(err => {
                assert.strictEqual(err, failure);
                done();
            });
        });

        it('should keep only the tenant rules of a bucket entry', async () => {
            await setup();
            const t1 = buildRule({ id: 't1' });
            const g1 = buildRule({ id: 'g1', arn: globalArn });
            const t2 = buildRule({ id: 't2' });
            await filter(bucketEntry('b1', [t1, g1, t2]));
            const expected = stored('b1', [t1, t2]);
            assert.deepStrictEqual(ext._ruleStore.getConfig('b1'), expected);
            await waitFor(async () => (await nodeData('b1')) !== null);
            assert.deepStrictEqual(await nodeData('b1'), expected);
        });

        [
            ['no rules', undefined],
            ['an empty queueConfig', []],
            ['only global rules', [buildRule({ arn: globalArn })]],
        ].forEach(([name, queueConfig]) => {
            it(`should remove the copy when a bucket entry holds no tenant rule: ${name}`, async () => {
                await setup();
                await filter(bucketEntry('b1', [buildRule()]));
                await waitFor(() => hasNode('b1'));
                await filter(bucketEntry('b1', queueConfig));
                assert.strictEqual(ext._ruleStore.getConfig('b1'), undefined);
                await waitFor(async () => !(await hasNode('b1')));
            });
        });

        it('should remove the copy when the tenant rules become global', async () => {
            await setup();
            await filter(bucketEntry('b1', [buildRule({ id: 'r1', arn: tenantArn })]));
            await waitFor(() => hasNode('b1'));
            await filter(bucketEntry('b1', [buildRule({ id: 'r1', arn: globalArn })]));
            assert.strictEqual(ext._ruleStore.getConfig('b1'), undefined);
            await waitFor(async () => !(await hasNode('b1')));
        });

        it('should remove the rules of a deleted bucket', async () => {
            await setup();
            await filter(bucketEntry('b1', [buildRule()]));
            await waitFor(() => hasNode('b1'));
            await filter({ type: 'del', bucket: 'b1' });
            assert.strictEqual(ext._ruleStore.getConfig('b1'), undefined);
            await waitFor(async () => !(await hasNode('b1')));
        });

        [
            ['an internal bucket of the users', { bucket: 'users..bucket' }],
            ['an internal bucket with two dots', { bucket: 'b..c' }],
            ['an invalid value', { bucket: 'b1', value: '{' }],
            ['no bucket', { bucket: undefined }],
        ].forEach(([name, override]) => {
            it(`should skip an entry that holds no rules: ${name}`, async () => {
                await setup();
                const setConfig = sinon.spy(ext._ruleStore, 'setConfig');
                const removeConfig = sinon.spy(ext._ruleStore, 'removeConfig');
                await filter({ ...bucketEntry('b1', [buildRule()]), ...override });
                sinon.assert.notCalled(setConfig);
                sinon.assert.notCalled(removeConfig);
            });
        });

        [
            ['no key', undefined],
            ['a key', 'k1'],
        ].forEach(([name, key]) => {
            it(`should skip an entry of an MPU shadow bucket: ${name}`, async () => {
                await setup();
                const setConfig = sinon.spy(ext._ruleStore, 'setConfig');
                const removeConfig = sinon.spy(ext._ruleStore, 'removeConfig');
                const processObject = sinon.spy(ext, '_processObjectEntry');
                const getConfig = sinon.spy(ext._ruleStore, 'getConfig');
                const before = await readCounters();
                const entry = key === undefined
                    ? bucketEntry(`${mpuBucketPrefix}b1`, [buildRule()])
                    : buildObjectEntry({ bucket: `${mpuBucketPrefix}b1`, key });
                await filter(entry);
                sinon.assert.notCalled(setConfig);
                sinon.assert.notCalled(removeConfig);
                sinon.assert.notCalled(processObject);
                sinon.assert.notCalled(getConfig);
                assert.deepStrictEqual(await readCounters(), before);
            });
        });

        it('should skip an entry with a null value', async () => {
            await setup();
            const setConfig = sinon.spy(ext._ruleStore, 'setConfig');
            const removeConfig = sinon.spy(ext._ruleStore, 'removeConfig');
            const processObject = sinon.spy(ext, '_processObjectEntry');
            await filter(buildObjectEntry({ bucket: 'b1', key: 'k1', value: 'null' }));
            sinon.assert.notCalled(setConfig);
            sinon.assert.notCalled(removeConfig);
            sinon.assert.notCalled(processObject);
        });

        [
            ['attributes that do not parse', { type: 'put', bucket: 'b1', value: JSON.stringify({ attributes: '{' }) }],
            ['a value that is not a bucket record', { type: 'put', bucket: 'b1', value: '{}' }],
        ].forEach(([name, entry]) => {
            it(`should keep the rules when the entry holds ${name}`, async () => {
                await setup();
                const rules = [buildRule()];
                await filter(bucketEntry('b1', rules));
                const removeConfig = sinon.spy(ext._ruleStore, 'removeConfig');
                await filter(entry);
                assert.deepStrictEqual(ext._ruleStore.getConfig('b1'), stored('b1', rules));
                sinon.assert.notCalled(removeConfig);
                sinon.assert.calledOnce(logger.error);
            });
        });
    });

    describe('object entries', () => {
        const topic = 'test-topic';
        const tp = '00-abcdef1234567890abcdef1234567890-1234567890abcdef-01';
        const ts = 'congo=t61rcWkgMzE';
        const logPosition = { offset: 1234, entryIndex: 1 };
        const objectValue = {
            'originOp': 's3:ObjectCreated:Put',
            'dataStoreName': 'us-east-1',
            'content-length': 5,
            'last-modified': '2026-01-01T00:00:00.000Z',
            'md-model-version': 5,
            'traceContext': { traceparent: tp, tracestate: ts },
        };
        let PopulatorClass;
        let ext;
        let logger;
        let rules;
        let batch;

        before(() => {
            PopulatorClass = require('../../../extensions/s3BucketNotification')
                .queuePopulatorExtension();
        });

        const filter = entry => new Promise(resolve => ext.filterAsync(entry, err => resolve(err)));
        const entryOf = (overrides = {}) => buildObjectEntry({
            bucket: 'b1', key: 'k1', value: objectValue, logPosition, ...overrides,
        });
        const rulesOf = queueConfig => ({ bucket: 'b1', notificationConfiguration: { queueConfig } });
        const published = () => (batch[topic] || []);

        beforeEach(() => {
            stubConfigFile(buildConfig({ block: {} }));
            logger = buildLogger();
            // the rule copy is a fake, so no ZooKeeper is needed
            rules = { getConfig: sinon.stub().returns(rulesOf([buildRule()])) };
            ext = new PopulatorClass({ config: { topic }, logger, zkClient: null });
            ext._ruleStore = rules;
            // a real batch, so a publish call outside it fails the test
            batch = {};
            ext.setBatch(batch);
        });

        afterEach(() => {
            ext?.unsetBatch();
            ext = null;
            batch = null;
        });

        it('should publish one message for an entry that matches a tenant rule', async () => {
            const before = await readCounters();
            assert.strictEqual(await filter(entryOf()), undefined);
            assert.strictEqual(published().length, 1);
            const [item] = published();
            assert.strictEqual(item.key, encodeURIComponent(`${tenantArn}/b1/k1`));
            assert.deepStrictEqual(item.headers, [{ traceparent: tp }, { tracestate: ts }]);
            assert.deepStrictEqual(JSON.parse(item.message), {
                bucket: 'b1',
                key: 'k1',
                eventType: 's3:ObjectCreated:Put',
                versionId: null,
                dateTime: '2026-01-01T00:00:00.000Z',
                region: 'us-east-1',
                size: '5',
                schemaVersion: '5',
                destinationArn: tenantArn,
                configurationId: 'rule1',
                envelopeVersion: 1,
                sequencer: '00000000000004D200000001',
            });
            const after = await readCounters();
            assert.strictEqual(after.read, before.read + 1);
            assert.strictEqual(after.published, before.published + 1);
        });

        it('should publish nothing when no tenant rule matches', async () => {
            rules.getConfig.returns(rulesOf([buildRule({ arn: globalArn })]));
            const before = await readCounters();
            assert.strictEqual(await filter(entryOf()), undefined);
            assert.strictEqual(published().length, 0);
            const after = await readCounters();
            assert.strictEqual(after.read, before.read + 1);
            assert.strictEqual(after.published, before.published);
        });

        const unsupportedEvent = 's3:ObjectCreated:Unknown';
        // the event falls under the wildcard of the rule, so only the supported events check drops it
        [
            ['a shadowed master', { value: { ...objectValue, versionId: 'v1' } }],
            ['an overhead event type that is not supported', { overheadFields: { originOp: unsupportedEvent } }],
            ['an event type outside the supported events', { value: { ...objectValue, originOp: unsupportedEvent } }],
        ].forEach(([name, overrides]) => {
            it(`should skip an entry with ${name}`, async () => {
                const before = await readCounters();
                assert.strictEqual(await filter(entryOf(overrides)), undefined);
                assert.strictEqual(published().length, 0);
                const after = await readCounters();
                assert.strictEqual(after.read, before.read + 1);
                assert.strictEqual(after.published, before.published);
            });
        });

        it('should use the delete event type for a delete with no event type', async () => {
            const value = { ...objectValue };
            delete value.originOp;
            const overheadFields = { versionId: '0000123', commitTimestamp: '2026-01-02T00:00:00.000Z' };
            rules.getConfig.returns(rulesOf([buildRule({ events: ['s3:ObjectRemoved:*'] })]));
            const before = await readCounters();
            assert.strictEqual(await filter(entryOf({ type: 'del', value, overheadFields })), undefined);
            assert.strictEqual(published().length, 1);
            const message = JSON.parse(published()[0].message);
            assert.strictEqual(message.eventType, 's3:ObjectRemoved:Delete');
            assert.strictEqual(message.versionId, overheadFields.versionId);
            assert.strictEqual(message.dateTime, overheadFields.commitTimestamp);
            const after = await readCounters();
            assert.strictEqual(after.read, before.read + 1);
            assert.strictEqual(after.published, before.published + 1);
        });

        it('should publish nothing for a put with no event type', async () => {
            rules.getConfig.returns(rulesOf([buildRule({ events: ['s3:ObjectRemoved:*'] })]));
            assert.strictEqual(await filter(entryOf({ value: { ...objectValue, originOp: undefined } })), undefined);
            assert.strictEqual(published().length, 0);
        });

        it('should key the message by destination, bucket and object', async () => {
            const versionKey = `k1${String.fromCharCode(0)}0000123`;
            await filter(entryOf({ key: versionKey, value: { ...objectValue, versionId: '0000123' } }));
            assert.strictEqual(published().length, 1);
            assert.strictEqual(decodeURIComponent(published()[0].key), `${tenantArn}/b1/k1`);
            assert.strictEqual(JSON.parse(published()[0].message).versionId, '0000123');
        });

        it('should let an error of the callback escape and call it once', () => {
            const failure = new Error('callback failed');
            const cb = sinon.stub().throws(failure);
            assert.throws(() => ext.filterAsync(entryOf(), cb), failure);
            sinon.assert.calledOnce(cb);
        });

        it('should publish nothing and pass an error when the entry has no log position', async () => {
            const before = await readCounters();
            const cb = sinon.spy();
            ext.filterAsync(entryOf({ logPosition: undefined }), cb);
            sinon.assert.calledOnce(cb);
            const [err] = cb.firstCall.args;
            assert(err && err.is.InternalError);
            sinon.assert.calledOnce(logger.error);
            assert.strictEqual(published().length, 0);
            const after = await readCounters();
            assert.strictEqual(after.read, before.read + 1);
            assert.strictEqual(after.published, before.published);
        });
    });
});
