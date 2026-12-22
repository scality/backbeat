const assert = require('assert');
const sinon = require('sinon');
const { Producer } = require('node-rdkafka');

const { CODES } = require('node-rdkafka');
const BackbeatProducer = require('../../../lib/BackbeatProducer');
const KafkaBacklogMetrics = require('../../../lib/KafkaBacklogMetrics');
const IndexingProducer = require('../../../extensions/indexing/IndexingProducer');

describe('IndexingProducer ::', () => {
    // no zstd in some local builds of librdkafka
    const params = { kafka: { hosts: 'localhost:9092' }, topic: 's3index.changes', compressionType: 'none' };
    let rdkafkaConnect;

    beforeEach(() => {
        // build the client without connecting to a broker
        rdkafkaConnect = sinon.stub(Producer.prototype, 'connect');
    });

    afterEach(() => {
        sinon.restore();
        delete process.env.KAFKA_TOPIC_PREFIX;
    });

    it('should use the murmur2_random partitioner, like the Java producer', () => {
        const producer = new IndexingProducer(params);
        assert.strictEqual(producer.topicConfig.partitioner, 'murmur2_random');
        // the settings of the base producer stay
        assert.strictEqual(producer.topicConfig['request.required.acks'], -1);
    });

    it('should keep the topic name as configured, whatever the topic prefix of backbeat', () => {
        process.env.KAFKA_TOPIC_PREFIX = 'backbeat-';
        const producer = new IndexingProducer(params);
        assert.strictEqual(producer._topic, 's3index.changes');
    });

    it('should leave the partitioner of the other producers of backbeat alone', () => {
        const producer = new BackbeatProducer({ ...params, topic: 't' });
        assert.strictEqual(producer.topicConfig.partitioner, undefined);
    });

    it('should not ask the cluster for the backbeat sanity check topic when it connects', () => {
        const producer = new IndexingProducer(params);
        const getMetadata = sinon.stub(producer._producer, 'getMetadata');
        assert(rdkafkaConnect.calledOnce);
        rdkafkaConnect.firstCall.args[1](null);
        assert(getMetadata.notCalled);
        // the base producer does ask
        const base = new BackbeatProducer({ ...params, topic: 't' });
        const baseGetMetadata = sinon.stub(base._producer, 'getMetadata');
        rdkafkaConnect.secondCall.args[1](null);
        assert(baseGetMetadata.calledOnce);
        assert.strictEqual(baseGetMetadata.firstCall.args[0].topic, 'backbeat-sanitycheck');
    });

    it('should report a failed connection as an error event', done => {
        const producer = new IndexingProducer(params);
        producer.once('error', err => {
            assert.strictEqual(err.message, 'no broker');
            done();
        });
        rdkafkaConnect.firstCall.args[1](new Error('no broker'));
    });

    it('should poll for delivery reports at the configured interval', () => {
        const producer = new IndexingProducer({ ...params, pollIntervalMs: 50 });
        assert.strictEqual(producer._pollIntervalMs, 50);
    });

    describe('isolation from the metrics and logs of backbeat ::', () => {
        const report = { topic: 's3index.changes', partition: 0, offset: 1, timestamp: 1000, key: Buffer.from('k') };
        const ctx = () => ({ cbOnce: sinon.stub(), receivedReports: [], pendingReportsCount: 1 });

        it('should not feed the backlog metrics of backbeat with its delivery reports', () => {
            const published = sinon.stub(KafkaBacklogMetrics, 'onMessagePublished');
            const received = sinon.stub(KafkaBacklogMetrics, 'onDeliveryReportReceived');
            const producer = new IndexingProducer(params);
            const ok = ctx();
            producer.onDeliveryReport(null, { ...report, opaque: ok });
            assert(ok.cbOnce.calledOnce);
            producer.on('error', () => {});
            const failed = ctx();
            producer.onDeliveryReport(new Error('boom'), { ...report, opaque: failed });
            assert(failed.cbOnce.calledOnce);
            assert(published.notCalled);
            assert(received.notCalled);
        });

        it('should not publish the statistics of the indexing cluster as backbeat Kafka metrics', () => {
            const producer = new IndexingProducer(params);
            assert.strictEqual(producer._producer.listenerCount('event.stats'), 0);
            assert.strictEqual(producer.producerConfig['statistics.interval.ms'], 0);
            const base = new BackbeatProducer({ ...params, topic: 't' });
            assert.strictEqual(base._producer.listenerCount('event.stats'), 1);
        });

        it('should never log the producer parameters', () => {
            const producer = new IndexingProducer({
                ...params,
                producerParams: { 'sasl.password': 'hunter2-secret', 'sasl.username': 'indexer' },
            });
            const error = sinon.spy(producer._log, 'error');
            producer.on('error', () => {});
            producer.onEventError({ code: CODES.ERRORS.ERR__ALL_BROKERS_DOWN, message: 'all brokers down' });
            producer.onEventError({ code: CODES.ERRORS.ERR__TRANSPORT, message: 'transport' });
            assert(error.called);
            assert(!JSON.stringify(error.args).includes('hunter2-secret'));
        });

        it('should bound its local queue and give up on a message after the delivery timeout', () => {
            const producer = new IndexingProducer({ ...params, maxQueuedMessages: 1200, messageTimeoutMs: 4000 });
            const c = producer.producerConfig;
            assert.strictEqual(c['queue.buffering.max.messages'], 1200);
            assert.strictEqual(c['max.in.flight.requests.per.connection'], 1);
        });

        it('should set the delivery timeout where librdkafka reads it: the topic configuration', () => {
            const producer = new IndexingProducer({ ...params, messageTimeoutMs: 4000 });
            // `message.timeout.ms` is a topic property: the client was built with it
            assert.strictEqual(producer.topicConfig['message.timeout.ms'], 4000);
            assert.strictEqual(producer._producer.topicConfig['message.timeout.ms'], 4000);
            assert.strictEqual(producer._producer.topicConfig.partitioner, 'murmur2_random');
            assert.strictEqual(producer.producerConfig['message.timeout.ms'], undefined);
        });

        it('should not emit an error event for each failed message of a batch', () => {
            const producer = new IndexingProducer(params);
            const errors = [];
            producer.on('error', err => errors.push(err));
            const sendCtx = { cbOnce: sinon.stub(), receivedReports: [], pendingReportsCount: 50 };
            for (let i = 0; i < 50; i++) {
                producer.onDeliveryReport(new Error('timed out'), { ...report, opaque: sendCtx });
            }
            assert.strictEqual(errors.length, 0);
            assert.strictEqual(sendCtx.cbOnce.callCount, 50); // wrapped in jsutil.once by the caller
        });
    });
});
