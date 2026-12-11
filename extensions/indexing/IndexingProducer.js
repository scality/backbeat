const joi = require('joi');
const { CODES } = require('node-rdkafka');

const BackbeatProducer = require('../../lib/BackbeatProducer');
const constants = require('./constants');

/**
 * Producer of the indexing stack's Kafka cluster.
 *
 * It differs from the producer of the log reader on three points: it writes to
 * another cluster, it keeps the topic name as configured (no
 * KAFKA_TOPIC_PREFIX, the topic belongs to the indexing stack), and its
 * partitioner is murmur2_random so that a key lands in the partition other
 * producers of the stack (the lister, the notification forwarder) choose for it.
 */
class IndexingProducer extends BackbeatProducer {
    getClientId() {
        return 'IndexingProducer';
    }

    constructor(config) {
        super(config);
        // the base constructor publishes the statistics of the client as metrics of backbeat
        this._producer.removeAllListeners('event.stats');
    }

    getConfigJoi() {
        return super.getConfigJoi().keys({
            // messages librdkafka keeps in its own queue, and how long it
            // tries to deliver one: both bounded, so that a stopped cluster
            // fills neither memory nor time
            maxQueuedMessages: joi.number().integer().greater(0),
            messageTimeoutMs: joi.number().greater(0),
        });
    }

    setFromConfig(joiResult) {
        super.setFromConfig(joiResult);
        this._topic = joiResult.topic;
        this._maxQueuedMessages = joiResult.maxQueuedMessages;
        this._messageTimeoutMs = joiResult.messageTimeoutMs;
    }

    get producerConfig() {
        const config = {
            ...super.producerConfig,
            // one request at a time per broker: a retry by librdkafka cannot reorder the messages of a key
            'max.in.flight.requests.per.connection': 1,
            // no statistics: they would be published as metrics of backbeat's own Kafka
            'statistics.interval.ms': 0,
        };
        if (this._maxQueuedMessages) {
            config['queue.buffering.max.messages'] = this._maxQueuedMessages;
        }
        return config;
    }

    // Differs from BackbeatProducer on purpose: the report is not fed to
    // KafkaBacklogMetrics, which describes the topics of backbeat's own cluster.
    onDeliveryReport(error, report) {
        const sendCtx = report.opaque;
        sendCtx.receivedReports.push(report);
        --sendCtx.pendingReportsCount;
        if (error) {
            // no 'error' event per message: a failed batch of 500 would be 500
            // log lines; the sender of the populator logs the batch once
            return sendCtx.cbOnce(error);
        }
        if (sendCtx.pendingReportsCount === 0) {
            sendCtx.cbOnce(null, sendCtx.receivedReports);
        }
        return undefined;
    }

    // Differs from BackbeatProducer on purpose: that one logs the whole producer
    // configuration, which holds `producerParams` (SASL passwords, key passwords).
    onEventError(error) {
        this._log.error('indexing producer error', { code: error.code, error: error.message });
        if (error.code === CODES.ERRORS.ERR__ALL_BROKERS_DOWN || error.code === CODES.ERRORS.ERR__TRANSPORT) {
            this.emit('error', error);
        }
    }

    // BackbeatProducer.connect() then asks the cluster for the topic
    // `backbeat-sanitycheck`: not on a cluster that is not backbeat's (it can
    // fail the start, or create that topic there).
    connect() {
        this._producer.connect({ timeout: 30000 }, err => {
            if (err) {
                this.emit('error', err);
            }
        });
    }

    // `partitioner` and `message.timeout.ms` are topic-level settings:
    // node-rdkafka replaces the topic defaults of the client by this object, so
    // they have to be set here and not in the client configuration.
    get topicConfig() {
        return {
            ...super.topicConfig,
            partitioner: constants.partitioner,
            ...(this._messageTimeoutMs && { 'message.timeout.ms': this._messageTimeoutMs }),
        };
    }
}

module.exports = IndexingProducer;
