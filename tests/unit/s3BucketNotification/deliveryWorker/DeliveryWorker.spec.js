'use strict';

const assert = require('assert');
const util = require('util');
const sinon = require('sinon');

const BackbeatConsumer = require('../../../../lib/BackbeatConsumer');
const { buildTenantEvent, tenantArn } = require('../../../utils/tenantEventMessage');
const { buildFakeDelivery, secret } = require('../../../utils/fakeDelivery');
const { withoutTopicPrefix } = require('../../../utils/withoutTopicPrefix');

const topic = 'test-tenant-topic';

function buildLogger() {
    return { info: sinon.spy(), error: sinon.spy(), debug: sinon.spy(), warn: sinon.spy(), trace: sinon.spy() };
}

const entryOf = value => ({
    topic, partition: 0, offset: 7, key: Buffer.from('k'),
    // a null value stays null: it is a Kafka tombstone
    value: value === null || Buffer.isBuffer(value) ? value : Buffer.from(JSON.stringify(value)),
});

describe('DeliveryWorker', () => {
    let DeliveryWorker;
    let delivery;
    let log;
    let worker;
    let consumers;
    let restorePrefix;

    // loaded here, so that a missing module fails these tests and no other
    before(() => {
        DeliveryWorker = require('../../../../extensions/s3BucketNotification/deliveryWorker/DeliveryWorker');
    });

    beforeEach(() => {
        restorePrefix = withoutTopicPrefix();
        delivery = buildFakeDelivery();
        log = buildLogger();
        consumers = [];
        worker = new DeliveryWorker({
            kafkaConfig: { hosts: 'localhost:9092', site: 'site1', consumerParams: { 'fetch.min.bytes': 1 } },
            topic,
            fetchRecord: delivery.fetchRecord,
            sender: delivery.sender,
            log,
        });
    });

    afterEach(() => {
        sinon.restore();
        restorePrefix();
        worker = null;
    });

    // the consumer is real, but it connects to nothing and the test emits its events
    function stubConsumer(closeDelayMs = 0) {
        sinon.stub(BackbeatConsumer.prototype, '_init').callsFake(function init() {
            consumers.push(this);
        });
        sinon.stub(BackbeatConsumer.prototype, 'subscribe');
        // a consumer that waits for its events in flight closes late
        sinon.stub(BackbeatConsumer.prototype, 'close').callsFake(cb => {
            setTimeout(() => {
                delivery.calls.push('consumer.close');
                cb();
            }, closeDelayMs);
        });
    }

    function deliver(value) {
        return new Promise(resolve => {
            const results = [];
            worker.processKafkaEntry(entryOf(value), (...args) => {
                results.push(args);
                // a second call would show in the results, so wait a turn
                setImmediate(() => resolve(results));
            });
        });
    }

    // where the entry of entryOf is in Kafka
    const where = { topic, partition: 0, offset: 7 };

    const errorLines = () => log.error.getCalls().map(call => call.args);

    describe('processKafkaEntry', () => {
        const rows = [
            ['a value that is not a JSON object', Buffer.from('null'), null, 'message_permanent', false],
            ['a null value', null, null, 'message_permanent', false],
            ['no destination ARN', buildTenantEvent({ destinationArn: undefined }), null, 'legacy_unstamped', false],
            ['an envelope version other than 1', buildTenantEvent({ envelopeVersion: 3 }), null,
                'message_permanent', false],
            ['an ARN that does not parse', buildTenantEvent({ destinationArn: 'nope' }), null,
                'destination_missing', false],
            ['a global ARN', buildTenantEvent({ destinationArn: 'arn:scality:bucketnotif:::d1' }), null,
                'global_unrouted', false],
            ['a fetch that finds no record', buildTenantEvent(), { onFetch: async () => ({ found: false }) },
                'destination_missing', true],
            ['a fetch that is unavailable', buildTenantEvent(), {
                onFetch: async () => { throw Object.assign(new Error('x'), { kind: 'unavailable' }); },
            }, 'record_unavailable', true],
            ['a fetch that is denied', buildTenantEvent(), {
                onFetch: async () => { throw Object.assign(new Error('x'), { kind: 'denied' }); },
            }, 'record_fetch_denied', true],
            ['a send that rejects with a drop class', buildTenantEvent(), {
                onSend: async () => { throw Object.assign(new Error('x'), { dropClass: 'endpoint_unreachable' }); },
            }, 'endpoint_unreachable', true],
            ['a send that rejects with no drop class', buildTenantEvent(), {
                onSend: async () => { throw new Error('x'); },
            }, 'internal_error', true],
            ['a send that rejects with a value that is not an error', buildTenantEvent(), {
                onSend: () => Promise.reject(undefined),
            }, 'internal_error', true],
            ['a fetch that rejects with a plain error', buildTenantEvent(), {
                onFetch: async () => { throw new Error('x'); },
            }, 'record_unavailable', true],
            ['an event that the worker cannot turn into a message', buildTenantEvent({ versionId: 5 }), null,
                'internal_error', true],
        ];

        rows.forEach(([name, value, behavior, dropClass, fetches]) => {
            it(`should drop with ${dropClass} for ${name}`, async () => {
                Object.assign(delivery, behavior);
                const results = await deliver(value);
                assert.deepStrictEqual(results, [[]]);
                const lines = errorLines();
                assert.strictEqual(lines.length, 1);
                assert.strictEqual(lines[0][1].dropClass, dropClass);
                assert.strictEqual(delivery.fetches.length, fetches ? 1 : 0);
                if (!fetches) {
                    assert.strictEqual(delivery.sends.length, 0);
                }
            });
        });

        it('should log the class, Kafka position, bucket, key, version, ARN and sequencer of a drop', async () => {
            await deliver(buildTenantEvent({ envelopeVersion: 3 }));
            assert.deepStrictEqual(errorLines()[0][1], {
                dropClass: 'message_permanent',
                ...where,
                bucket: 'b1',
                key: 'k1',
                versionId: null,
                destinationArn: tenantArn,
                sequencer: '00000000000004D200000001',
            });
        });

        it('should send the event to the record of its ARN', async () => {
            const results = await deliver(buildTenantEvent());
            assert.deepStrictEqual(results, [[]]);
            assert.deepStrictEqual(delivery.fetches, [{ accountId: '123456789012', name: 'destination1' }]);
            assert.strictEqual(delivery.sends.length, 1);
            assert.strictEqual(delivery.sends[0].record, delivery.record);
            assert.strictEqual(delivery.sends[0].key, 'b1/k1');
            assert(Buffer.isBuffer(delivery.sends[0].value));
            assert.strictEqual(errorLines().length, 0);
            assert.strictEqual(log.info.callCount, 1);
        });

        it('should wait for the result before done', async () => {
            let release;
            delivery.onSend = () => new Promise(resolve => { release = resolve; });
            const done = sinon.spy();
            worker.processKafkaEntry(entryOf(buildTenantEvent()), done);
            await new Promise(resolve => setTimeout(resolve, 20));
            assert.strictEqual(delivery.sends.length, 1);
            assert.strictEqual(done.callCount, 0);
            release();
            await new Promise(resolve => setTimeout(resolve, 20));
            assert.strictEqual(done.callCount, 1);
            assert.deepStrictEqual(done.firstCall.args, []);
        });

        it('should name the Kafka message in the drop line of a message with no event', async () => {
            await deliver(Buffer.from('{not json'));
            assert.deepStrictEqual(errorLines()[0][1], {
                dropClass: 'message_permanent',
                ...where,
                bucket: undefined,
                key: undefined,
                versionId: undefined,
                destinationArn: undefined,
                sequencer: undefined,
            });
        });

        it('should not call a delivered event dropped when the delivered line throws', async () => {
            log.info = sinon.stub().throws(new Error('log is broken'));
            const results = await deliver(buildTenantEvent());
            assert.deepStrictEqual(results, [[]]);
            assert.strictEqual(delivery.sends.length, 1);
            assert(log.info.called);
            assert.strictEqual(errorLines().length, 0);
        });

        it('should call done one time when the log throws', async () => {
            log.error = sinon.stub().throws(new Error('log is broken'));
            const results = await deliver(buildTenantEvent({ envelopeVersion: 3 }));
            assert.deepStrictEqual(results, [[]]);
            assert(log.error.called);
        });

        it('should log the Kafka position, bucket, key, version, ARN and sequencer of a delivered event', async () => {
            await deliver(buildTenantEvent());
            assert.strictEqual(log.info.callCount, 1);
            assert.deepStrictEqual(log.info.firstCall.args, ['event delivered', {
                ...where,
                bucket: 'b1',
                key: 'k1',
                versionId: null,
                destinationArn: tenantArn,
                sequencer: '00000000000004D200000001',
            }]);
        });

        it('should keep the record out of the logs', async () => {
            await deliver(buildTenantEvent());
            delivery.onSend = async () => {
                throw Object.assign(new Error(`bad login ${secret}`), { dropClass: 'endpoint_auth' });
            };
            await deliver(buildTenantEvent());
            delivery.onSend = async () => { throw new Error(`bad login ${secret}`); };
            await deliver(buildTenantEvent());
            delivery.onFetch = async () => { throw new Error(`bad login ${secret}`); };
            await deliver(buildTenantEvent());
            const calls = ['info', 'error', 'debug', 'warn', 'trace']
                .flatMap(level => log[level].getCalls().map(call => call.args));
            assert(calls.length >= 4);
            calls.forEach(args => {
                const text = util.inspect(args, { depth: null });
                assert(!text.includes(secret), text);
            });
        });
    });

    describe('start and stop', () => {
        it('should reject the start when the consumer fails', async () => {
            stubConsumer();
            const started = worker.start();
            consumers[0].emit('error', new Error('broker down'));
            await assert.rejects(started, /broker down/);
        });

        it('should start the consumer with the settings of the worker', async () => {
            stubConsumer();
            const started = worker.start();
            consumers[0].emit('ready');
            await started;
            const [consumer] = consumers;
            assert.strictEqual(consumer._kafkaHosts, 'localhost:9092');
            assert.strictEqual(consumer._site, 'site1');
            assert.deepStrictEqual(consumer._consumerParams, { 'fetch.min.bytes': 1 });
            assert.strictEqual(consumer._topic, topic);
            assert.strictEqual(consumer._groupId, topic);
            assert.strictEqual(consumer._concurrency, 200);
            assert.strictEqual(consumer._fromOffset, 'earliest');
        });

        it('should subscribe when the consumer is ready', async () => {
            stubConsumer();
            const started = worker.start();
            consumers[0].emit('ready');
            await started;
            assert.strictEqual(BackbeatConsumer.prototype.subscribe.callCount, 1);
        });

        it('should log a consumer error after the start', async () => {
            stubConsumer();
            const started = worker.start();
            consumers[0].emit('ready');
            await started;
            consumers[0].emit('error', new Error('broker down'));
            assert.strictEqual(errorLines().length, 1);
        });

        it('should close the consumer before the sender', async () => {
            stubConsumer(20);
            const started = worker.start();
            consumers[0].emit('ready');
            await started;
            await worker.stop();
            assert.deepStrictEqual(delivery.calls, ['consumer.close', 'sender.close']);
        });

        it('should close the sender when the worker never started', async () => {
            await worker.stop();
            assert.deepStrictEqual(delivery.calls, ['sender.close']);
        });

        it('should say that it is not ready before the start', () => {
            assert.strictEqual(worker.isReady(), false);
        });
    });
});
