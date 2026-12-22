'use strict';

const assert = require('assert');
const sinon = require('sinon');

const QueuePopulatorExtension = require('../../../lib/queuePopulator/QueuePopulatorExtension');
const {
    setupEnv, restoreEnv, buildConfig, stubConfigFile, newZkClient, buildRule, buildBucketdBucketEntry,
    buildObjectEntry, tenantArn, globalArn,
} = require('./utils');

const { mpuBucketPrefix } = require('@scality/arsenal').constants;

const startupLine = 's3BucketNotification switch is on';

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
                const entry = key === undefined
                    ? bucketEntry(`${mpuBucketPrefix}b1`, [buildRule()])
                    : buildObjectEntry({ bucket: `${mpuBucketPrefix}b1`, key });
                await filter(entry);
                sinon.assert.notCalled(setConfig);
                sinon.assert.notCalled(removeConfig);
                sinon.assert.notCalled(processObject);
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

        it('should leave an object entry alone', async () => {
            await setup();
            const setConfig = sinon.spy(ext._ruleStore, 'setConfig');
            const removeConfig = sinon.spy(ext._ruleStore, 'removeConfig');
            const publish = sinon.spy(ext, 'publish');
            await filter(buildObjectEntry({ bucket: 'b1', key: 'k1', value: { 'content-length': 1 } }));
            sinon.assert.notCalled(setConfig);
            sinon.assert.notCalled(removeConfig);
            sinon.assert.notCalled(publish);
        });
    });
});
