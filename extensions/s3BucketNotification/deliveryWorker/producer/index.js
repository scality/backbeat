const NotificationProducer = require('./NotificationProducer');
const { ProducerError } = require('./sendResult');

const { BACKSTOP_MARGIN_MS, CLOSE_LIMIT_MS } = NotificationProducer;

/**
 * @param {object} record - the destination record (brokers, topic,
 *   credentials). Only the client gets it.
 * @param {object} options
 * @param {object} options.client - { create(record, { sendTimeoutMs, log }) }
 *   gives a raw producer { connect, send, close }, each a promise
 * @param {number} options.sendTimeoutMs - the deadline of each send
 * @param {object} options.log - werelogs logger
 * @returns {NotificationProducer} not connected
 * @throws {TypeError} when sendTimeoutMs is not a positive finite number
 * @throws {ProducerError} of kind connect when the client cannot create
 */
function createProducer(record, { client, sendTimeoutMs, log }) {
    if (!Number.isFinite(sendTimeoutMs) || sendTimeoutMs <= 0) {
        throw new TypeError('sendTimeoutMs must be a positive finite number');
    }
    let raw;
    try {
        raw = client.create(record, { sendTimeoutMs, log });
    } catch (err) {
        throw ProducerError.fromConnect(err);
    }
    return new NotificationProducer(raw, { sendTimeoutMs, log });
}

module.exports = { createProducer, BACKSTOP_MARGIN_MS, CLOSE_LIMIT_MS };
