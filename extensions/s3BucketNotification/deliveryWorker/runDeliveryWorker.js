'use strict';

const { extensionName } = require('../constants');
const { findSwitchSource } = require('../switchSource');
const DeliveryWorker = require('./DeliveryWorker');

/**
 * Starts the delivery worker, after the checks that a deployment can fail.
 *
 * @param {Object} params - what to start with
 * @param {Config} params.config - loaded configuration
 * @param {function} params.createParts - builds `{ fetchRecord, sender }` from
 * `{ config, log }`, and throws when it cannot
 * @param {Logger} params.log - logger
 * @returns {Promise<DeliveryWorker>} the worker, once it is ready
 * @throws {Error} when the config has no block for the extension, which is
 * its switch, or when the parts or the consumer cannot start
 */
async function runDeliveryWorker({ config, createParts, log }) {
    const block = config.extensions?.[extensionName];
    if (block === undefined) {
        throw new Error(`the delivery worker needs the block extensions.${extensionName} in the configuration`);
    }
    log.info(`${extensionName} switch is on`, { source: findSwitchSource(config) });
    const { fetchRecord, sender } = createParts({ config, log });
    const worker = new DeliveryWorker({
        kafkaConfig: config.kafka,
        topic: block.topic,
        fetchRecord,
        sender,
        log,
    });
    await worker.start();
    return worker;
}

module.exports = { runDeliveryWorker };
