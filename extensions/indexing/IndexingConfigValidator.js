const joi = require('joi');

const { extensionConfigValidator } = require('../../lib/config/extensionConfigValidator');
const { KAFKA_PRODUCER_PARAMS_SCHEMA } = require('../../lib/config.joi');
const constants = require('./constants');

const joiSchema = joi.object({
    // Kafka cluster of the indexing stack: it is not the cluster of backbeat
    kafka: joi
        .object({
            hosts: joi.string().required(),
            // librdkafka settings of that cluster, e.g. SASL or SSL
            producerParams: KAFKA_PRODUCER_PARAMS_SCHEMA,
            compressionType: joi.string().default('none'),
            requiredAcks: joi.number().default(-1),
        })
        .required(),
    topic: joi.string().default(constants.defaultTopic),
    // a bucket is indexed when it carries this tag
    tag: joi
        .object({
            key: joi.string().default(constants.defaultTagKey),
            value: joi.string().default(constants.defaultTagValue),
        })
        .default(),
    // compared with the lower-cased bucket name of the log entries
    bucketMetastore: joi.string().lowercase().default('__metastore'),
    // buckets whose tag state is kept in memory
    maxCachedBuckets: joi.number().integer().greater(0).default(10000),
    // how long an answer on the tags of a bucket is trusted: a tag changed on a
    // raft session another populator reads is noticed within this time (0: for
    // ever; only meaningful when the log source is bucketd, which allows the
    // read that refreshes the answer)
    tagCacheTtlMs: joi.number().integer().min(0).default(60000),
    // The extension never delays or fails the shared batch of the populator:
    // messages wait in a bounded in-memory queue and a background sender ships
    // them. When the queue is full, or a batch fails after its retries, the
    // messages are dropped and counted.
    maxQueued: joi.number().integer().greater(0).default(5000),
    // events of buckets whose tags are being read wait here, apart from the
    // send queue; beyond it they are dropped and counted
    maxHeld: joi.number().integer().greater(0).default(5000),
    sendBatchSize: joi.number().integer().greater(0).max(joi.ref('maxQueued')).default(500),
    sendTimeoutMs: joi.number().greater(0).default(5000),
    sendRetries: joi.number().integer().min(0).default(3),
    sendRetryDelayMs: joi.number().min(0).default(200),
    // how often the producer polls for delivery reports
    pollIntervalMs: joi.number().greater(0).default(100),
    // time given to the queue to empty when the populator closes
    closeTimeoutMs: joi.number().min(0).default(5000),
    // time given to the read of the attributes of a bucket not seen yet
    lookupTimeoutMs: joi.number().greater(0).default(5000),
});

module.exports = {
    indexingConfigValidator: extensionConfigValidator(constants.extensionName, joiSchema),
};
