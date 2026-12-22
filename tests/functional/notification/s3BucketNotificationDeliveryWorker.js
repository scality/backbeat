'use strict';

const assert = require('assert');
const { promisify } = require('util');
const Kafka = require('node-rdkafka');
const werelogs = require('werelogs');

const BackbeatConsumer = require('../../../lib/BackbeatConsumer');
const BackbeatProducer = require('../../../lib/BackbeatProducer');
const testConfig = require('../../config.json');
const { buildTenantEvent } = require('../../utils/tenantEventMessage');
const { buildFakeDelivery } = require('../../utils/fakeDelivery');
const { newTopicName, createTopic, removeTestTopics } = require('../../utils/kafkaTopics');
const { withoutTopicPrefix } = require('../../utils/withoutTopicPrefix');

const log = new werelogs.Logger('S3BucketNotificationDeliveryWorker:test');
const POLL_MS = 100;
// longer than the auto-commit interval of 5 s, so that a commit that should not
// happen has the time to happen
const AUTO_COMMIT_WAIT_MS = 7000;

async function waitFor(condition, what, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;
    while (!condition()) {
        if (Date.now() > deadline) {
            throw new Error(`timed out waiting for ${what}`);
        }
        await new Promise(resolve => setTimeout(resolve, POLL_MS));
    }
}

describe('S3 bucket notification delivery worker', function describeWorker() {
    this.timeout(60000);

    let DeliveryWorker;
    let tenantTopic;
    let destinationTopic;
    let producer;
    let reader;
    let worker;
    let delivery;
    let received;
    let restorePrefix;
    // lets the send that a test holds go, so that a failed test does not leave stop() waiting for it
    let release = () => {};

    // loaded here, so that a missing module fails these tests and no other
    before(() => {
        DeliveryWorker = require('../../../extensions/s3BucketNotification/deliveryWorker/DeliveryWorker');
    });

    async function publish(event) {
        const key = `${event.destinationArn}/${event.bucket}/${event.key}`;
        const entries = [{ key, message: JSON.stringify(event) }];
        await promisify(producer.sendToTopic).call(producer, tenantTopic, entries);
    }

    // a sender that writes to the second topic, as a real destination would receive it
    function buildSender() {
        delivery = buildFakeDelivery();
        delivery.onSend = async ({ key, value }) => {
            await promisify(producer.sendToTopic).call(producer, destinationTopic, [{ key, message: value }]);
        };
    }

    function startWorker() {
        worker = new DeliveryWorker({
            kafkaConfig: testConfig.kafka,
            topic: tenantTopic,
            fetchRecord: delivery.fetchRecord,
            sender: delivery.sender,
            log,
        });
        return worker.start();
    }

    async function committedOffset() {
        const consumer = new Kafka.KafkaConsumer({
            'group.id': tenantTopic,
            'metadata.broker.list': testConfig.kafka.hosts,
        }, {});
        try {
            await promisify(consumer.connect).call(consumer, {});
            const [{ offset }] = await promisify(consumer.committed).call(consumer, [
                { topic: tenantTopic, partition: 0 },
            ], 10000);
            return offset;
        } finally {
            await promisify(consumer.disconnect).call(consumer);
        }
    }

    async function cleanup() {
        release();
        const steps = [
            () => worker?.stop(),
            () => reader && promisify(reader.close).call(reader),
            () => producer && promisify(producer.close).call(producer),
            () => removeTestTopics(),
            () => restorePrefix?.(),
        ];
        for (const step of steps) {
            try {
                await step();
            } catch (err) {
                console.error(`cleanup step failed: ${err.message}`); // eslint-disable-line no-console
            }
        }
        worker = null;
        reader = null;
        producer = null;
        restorePrefix = null;
        release = () => {};
    }

    beforeEach(async () => {
        await cleanup();
        // the producer and the consumer add the prefix to a topic name, and this test names the topics
        restorePrefix = withoutTopicPrefix();
        tenantTopic = newTopicName();
        destinationTopic = newTopicName();
        received = [];
        await createTopic(tenantTopic);
        await createTopic(destinationTopic);
        buildSender();
        producer = new BackbeatProducer({ kafka: testConfig.kafka, pollIntervalMs: POLL_MS, compressionType: 'none' });
        await new Promise(resolve => producer.once('ready', resolve));
        reader = new BackbeatConsumer({
            kafka: testConfig.kafka,
            topic: destinationTopic,
            groupId: `${destinationTopic}-reader`,
            fromOffset: 'earliest',
            queueProcessor: (entry, done) => {
                received.push({ key: entry.key.toString(), value: JSON.parse(entry.value.toString()) });
                done();
            },
        });
        await new Promise((resolve, reject) => {
            reader.once('error', reject);
            reader.once('ready', () => {
                reader.subscribe();
                resolve();
            });
        });
    });

    afterEach(cleanup);

    it('should deliver a published event to a destination topic', async () => {
        await startWorker();
        await publish(buildTenantEvent());
        await waitFor(() => received.length === 1, 'the event at the destination');
        assert.strictEqual(received[0].key, 'b1/k1');
        const [record] = received[0].value.Records;
        assert.strictEqual(record.eventName, 's3:ObjectCreated:Put');
        assert.strictEqual(record.s3.bucket.name, 'b1');
        assert.strictEqual(record.s3.object.key, 'k1');
        assert.strictEqual(record.s3.object.sequencer, '00000000000004D200000001');
        assert.deepStrictEqual(delivery.fetches, [{ accountId: '123456789012', name: 'destination1' }]);
    });

    it('should read an event published before the first start', async () => {
        await publish(buildTenantEvent());
        await startWorker();
        await waitFor(() => received.length === 1, 'the event at the destination');
        assert.strictEqual(received[0].key, 'b1/k1');
    });

    it('should commit an event only after its result', async () => {
        const held = new Promise(resolve => { release = resolve; });
        const send = delivery.onSend;
        delivery.onSend = async params => {
            if (params.key === 'b1/k1') {
                await held;
            }
            return await send(params);
        };
        await startWorker();
        await publish(buildTenantEvent({ key: 'k1' }));
        await publish(buildTenantEvent({ key: 'k2', sequencer: '00000000000004D200000002' }));
        await waitFor(() => received.length === 1, 'the second event at the destination');
        assert.strictEqual(received[0].key, 'b1/k2');
        await new Promise(resolve => setTimeout(resolve, AUTO_COMMIT_WAIT_MS));
        // the offset of the first event is 0, so a committed offset of 1 or more is past it
        const before = await committedOffset();
        assert(!(before >= 1), `committed offset ${before} is past the first event`);
        release();
        await waitFor(() => received.length === 2, 'the first event at the destination');
        await worker.stop();
        assert.strictEqual(await committedOffset(), 2);
    });
});
