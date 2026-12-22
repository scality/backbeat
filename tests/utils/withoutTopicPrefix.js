'use strict';

/**
 * Removes the Kafka topic prefix from the environment, because the consumer
 * adds it to the name of its topic and a test compares that name.
 *
 * @returns {function} restores the value that the variable had
 */
function withoutTopicPrefix() {
    const saved = process.env.KAFKA_TOPIC_PREFIX;
    delete process.env.KAFKA_TOPIC_PREFIX;
    return () => {
        if (saved === undefined) {
            delete process.env.KAFKA_TOPIC_PREFIX;
        } else {
            process.env.KAFKA_TOPIC_PREFIX = saved;
        }
    };
}

module.exports = { withoutTopicPrefix };
