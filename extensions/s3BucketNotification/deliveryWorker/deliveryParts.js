'use strict';

/**
 * Builds the fetch of destination records and the sender of events. No
 * Kafka client exists yet to build the sender with, and a worker that reads
 * events it cannot send would lose them, so the process stops here.
 *
 * @param {Object} params - what the real builder will read
 * @param {Config} params.config - loaded configuration
 * @param {Logger} params.log - logger
 * @returns {{ fetchRecord: function, sender: Object }} the parts of the worker
 * @throws {Error} always, until the sender exists
 */
// eslint-disable-next-line no-unused-vars
function createDeliveryParts({ config, log }) {
    throw new Error('the delivery worker has no Kafka client to send events with yet');
}

module.exports = { createDeliveryParts };
