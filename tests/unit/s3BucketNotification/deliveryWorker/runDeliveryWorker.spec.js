'use strict';

const assert = require('assert');
const sinon = require('sinon');

const BackbeatConsumer = require('../../../../lib/BackbeatConsumer');
const { buildFakeDelivery } = require('../../../utils/fakeDelivery');
const { setupEnv, restoreEnv, buildConfig } = require('../utils');
const { withoutTopicPrefix } = require('../../../utils/withoutTopicPrefix');
const { defaultTopic } = require('../../../../extensions/s3BucketNotification/constants');

const switchLine = 's3BucketNotification switch is on';

function buildLogger() {
    return { info: sinon.spy(), error: sinon.spy(), debug: sinon.spy(), warn: sinon.spy(), trace: sinon.spy() };
}

describe('runDeliveryWorker', () => {
    let runDeliveryWorker;
    let DeliveryWorker;
    let delivery;
    let createParts;
    let consumers;
    let log;
    let restorePrefix;

    // loaded here, so that a missing module fails these tests and no other
    before(() => {
        const folder = '../../../../extensions/s3BucketNotification/deliveryWorker';
        ({ runDeliveryWorker } = require(`${folder}/runDeliveryWorker`));
        DeliveryWorker = require(`${folder}/DeliveryWorker`);
    });

    beforeEach(() => {
        setupEnv();
        restorePrefix = withoutTopicPrefix();
        delivery = buildFakeDelivery();
        createParts = sinon.stub().returns({ fetchRecord: delivery.fetchRecord, sender: delivery.sender });
        log = buildLogger();
        consumers = [];
        // the consumer is real, but it connects to nothing and says that it is
        // ready on its own, whenever the worker builds it
        sinon.stub(BackbeatConsumer.prototype, '_init').callsFake(function init() {
            consumers.push(this);
            setImmediate(() => this.emit('ready'));
        });
        sinon.stub(BackbeatConsumer.prototype, 'subscribe');
    });

    afterEach(() => {
        sinon.restore();
        restorePrefix();
        restoreEnv();
    });

    it('should refuse to start without its block', async () => {
        const config = buildConfig();
        await assert.rejects(runDeliveryWorker({ config, createParts, log }), /extensions\.s3BucketNotification/);
        assert.strictEqual(createParts.callCount, 0);
        assert.strictEqual(consumers.length, 0);
    });

    it('should name the source of the switch when the config file holds the block', async () => {
        const config = buildConfig({ block: {} });
        await runDeliveryWorker({ config, createParts, log });
        const lines = log.info.getCalls().filter(call => call.args[0] === switchLine);
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], { source: 'config file' });
        assert.strictEqual(consumers[0]._topic, defaultTopic);
    });

    it('should name the source of the switch when the overrides create the block', async () => {
        const config = buildConfig({
            extensions: {},
            overrides: { extensions: { s3BucketNotification: {} } },
        });
        await runDeliveryWorker({ config, createParts, log });
        const lines = log.info.getCalls().filter(call => call.args[0] === switchLine);
        assert.strictEqual(lines.length, 1);
        assert.strictEqual(lines[0].args[1].source, 'BACKBEAT_CONFIG_OVERRIDES');
    });

    it('should start the worker with the parts', async () => {
        const config = buildConfig({ block: { topic: 'own-topic' } });
        const worker = await runDeliveryWorker({ config, createParts, log });
        assert(worker instanceof DeliveryWorker);
        assert.deepStrictEqual(createParts.firstCall.args, [{ config, log }]);
        assert.strictEqual(consumers.length, 1);
        assert.strictEqual(consumers[0]._topic, 'own-topic');
        assert.strictEqual(consumers[0]._groupId, 'own-topic');
        assert(config.kafka.hosts);
        assert.strictEqual(consumers[0]._kafkaHosts, config.kafka.hosts);
    });

    it('should reject when the parts cannot be built, with no consumer', async () => {
        createParts.throws(new Error('no sender'));
        const config = buildConfig({ block: {} });
        await assert.rejects(runDeliveryWorker({ config, createParts, log }), /no sender/);
        assert.strictEqual(consumers.length, 0);
    });
});
