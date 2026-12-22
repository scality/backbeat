'use strict';

const { promisify } = require('util');

const BackbeatConsumer = require('../../../lib/BackbeatConsumer');
const { concurrency, fromOffset, dropClasses, deniedFetchKind } = require('./constants');
const { readTenantEvent, buildS3Message } = require('./tenantEvent');

/**
 * What a log line says about an event. It never holds the record: the record
 * has the credentials of the destination.
 *
 * @param {Object} [event] - event that was read, if any
 * @returns {Object} the fields to log
 */
function eventFields(event) {
    return {
        bucket: event?.bucket,
        key: event?.key,
        versionId: event?.versionId,
        destinationArn: event?.destinationArn,
        sequencer: event?.sequencer,
    };
}

/**
 * Reads the tenant events of one topic and sends each one to the destination
 * of its tenant.
 *
 * An event is committed when it is delivered or dropped, so that a crash
 * loses no event. A drop is logged with its class.
 */
class DeliveryWorker {
    /**
     * @param {Object} params - constructor params
     * @param {Object} params.kafkaConfig - Kafka config of backbeat
     * @param {string} params.topic - topic of the tenant events. The consumer
     * group has the same name
     * @param {function} params.fetchRecord - async function that gets the
     * record of a destination from its account and name. It is called with no
     * `this`, so a method must be bound or wrapped
     * @param {Object} params.sender - has `send({ record, key, value })`,
     * which resolves on the ack or rejects with an error that has a
     * `dropClass`, and `close()`, which returns a promise
     *
     * The loop has no time limit of its own: `fetchRecord` and `send` must
     * settle by themselves. One that never settles holds its event, its slot
     * of the concurrency, and the commit of every later offset of its
     * partition.
     * @param {Logger} params.log - logger
     */
    constructor({ kafkaConfig, topic, fetchRecord, sender, log }) {
        this._kafkaConfig = kafkaConfig;
        this._topic = topic;
        this._fetchRecord = fetchRecord;
        this._sender = sender;
        this._log = log;
        this._consumer = null;
    }

    /**
     * Connects the consumer and subscribes to the topic.
     *
     * @returns {Promise<undefined>} resolves when the consumer is ready, and
     * rejects with the error that the consumer gave before that
     */
    async start() {
        const { hosts, site, consumerParams } = this._kafkaConfig;
        const consumer = new BackbeatConsumer({
            kafka: { hosts, site, consumerParams },
            topic: this._topic,
            groupId: this._topic,
            concurrency,
            fromOffset,
            queueProcessor: this.processKafkaEntry.bind(this),
        });
        this._consumer = consumer;
        let ready = false;
        await new Promise((resolve, reject) => {
            consumer.on('error', err => {
                this._log.error('delivery consumer error', { topic: this._topic, error: err.message });
                if (!ready) {
                    reject(err);
                }
            });
            consumer.on('ready', () => {
                ready = true;
                consumer.subscribe();
                this._log.info('delivery worker is ready to consume', { topic: this._topic });
                resolve();
            });
        });
    }

    /**
     * Closes the consumer, which waits for the events in flight, and then the
     * sender. The other order would reject the sends of those events, and the
     * consumer would commit them as dropped.
     *
     * @returns {Promise<undefined>} resolves when both are closed
     */
    async stop() {
        if (this._consumer) {
            await promisify(this._consumer.close).call(this._consumer);
        }
        await this._sender.close();
    }

    /**
     * @returns {boolean} true when the consumer is connected
     */
    isReady() {
        return this._consumer?.isReady() ?? false;
    }

    /**
     * Handles one entry of the topic, and calls done one time after the event
     * is delivered or dropped, never with an error: an event that cannot be
     * delivered must not stop the others.
     *
     * @param {Object} entry - Kafka entry
     * @param {function} done - callback of BackbeatConsumer
     * @returns {undefined}
     */
    processKafkaEntry(entry, done) {
        // _handle logs its own failures, so a failure of the log itself must
        // not keep the entry from its result
        const where = { topic: entry.topic, partition: entry.partition, offset: entry.offset };
        this._handle(entry.value, where).catch(() => undefined).then(() => done());
    }

    // `where` is the place of the message in Kafka. A message that holds no
    // event has nothing else to find it by.
    _drop(dropClass, event, where, extra) {
        this._log.error('event dropped', { dropClass, ...where, ...eventFields(event), ...extra });
    }

    // The errors of the fetch and of the sender are logged by kind and code
    // only: their message can hold what a client reports back, such as a part
    // of the record.
    async _handle(value, where) {
        let event;
        let delivered = false;
        try {
            const read = readTenantEvent(value);
            event = read.event;
            if (read.dropClass) {
                this._drop(read.dropClass, event, where);
                return;
            }
            let found;
            try {
                found = await this._fetchRecord(read.destination);
            } catch (err) {
                const dropClass = err?.kind === deniedFetchKind ?
                    dropClasses.recordFetchDenied : dropClasses.recordUnavailable;
                this._drop(dropClass, event, where, { errorKind: err?.kind, errorCode: err?.code });
                return;
            }
            if (!found?.found) {
                this._drop(dropClasses.destinationMissing, event, where);
                return;
            }
            const message = buildS3Message(event);
            try {
                await this._sender.send({ record: found.record, ...message });
            } catch (err) {
                const dropClass = typeof err?.dropClass === 'string' ? err.dropClass : dropClasses.internalError;
                this._drop(dropClass, event, where, { errorName: err?.name, errorCode: err?.code });
                return;
            }
            delivered = true;
        } catch (err) {
            this._drop(dropClasses.internalError, event, where, { error: err?.message });
        }
        // outside the try: a log that throws must not make a delivered event
        // look dropped
        if (delivered) {
            this._log.info('event delivered', { ...where, ...eventFields(event) });
        }
    }
}

module.exports = DeliveryWorker;
