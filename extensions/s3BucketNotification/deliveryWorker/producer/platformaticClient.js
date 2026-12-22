// The Kafka client of the notification producer, on @platformatic/kafka. It
// gives the producer the raw producer that it expects: connect, send and
// close, each a promise, and each failure with one kind of sendResult.

// The package declares `exports` only, which the import resolver of the lint
// does not read.
// eslint-disable-next-line import/no-unresolved
const lib = require('@platformatic/kafka');

const { producerOptionsOf, kindOf } = require('./platformaticMapping');

// The error that the raw producer gives: our own text, with the kind and the
// code, and nothing of the library error, which can hold the record.
function rawError(kind, code) {
    const err = new Error(`kafka client failed with kind ${kind}`);
    err.kind = kind;
    if (code !== undefined) {
        err.code = code;
    }
    return err;
}

// The error of a library call, mapped. An error that the mapping cannot read
// is kind unknown, and nothing of it is kept.
function rawErrorOf(err) {
    try {
        const { kind, code } = kindOf(err);
        return rawError(kind, code);
    } catch {
        return rawError('unknown');
    }
}

/**
 * @param {object} library
 * @param {function} library.Producer - the producer class of the library
 * @param {object} library.loggers - the debug loggers of the library
 * @returns {{ create: function }} the client of the notification producer
 */
function createPlatformaticClient({ Producer, loggers }) {
    // The protocol log of the library writes the bytes of a login, with the
    // password, so it is turned off here, whoever turned it on.
    const protocolLog = loggers.protocol;
    const protocolLogWasOn = protocolLog.enabled === true;
    protocolLog.enabled = false;
    let warned = false;

    function create(record, { sendTimeoutMs, log }) {
        const options = producerOptionsOf(record, { sendTimeoutMs });
        if (protocolLogWasOn && !warned) {
            warned = true;
            log.warn('the protocol log of the Kafka library was on and writes logins, so it is off');
        }
        const producer = new Producer(options);
        const { Topic: topic, RequiredAcks: acks = -1, CompressionType: compression } = record.Connection;

        // A refused login of a send is a refused login of the destination, so
        // a send that has no answer when another one was refused is refused too.
        let refusals = 0;
        let closed = false;
        let closing = null;
        const pending = new Set();

        function send(key, value) {
            return new Promise((resolve, reject) => {
                if (closed) {
                    reject(rawError('closed'));
                    return;
                }
                const refusalsAtStart = refusals;
                const entry = { timer: null, done: false };
                entry.finish = err => {
                    if (entry.done) {
                        return;
                    }
                    entry.done = true;
                    clearTimeout(entry.timer);
                    pending.delete(entry);
                    if (err) {
                        reject(err);
                    } else {
                        resolve();
                    }
                };
                const afterRefusal = failure => (
                    failure.kind === 'timeout' && refusals > refusalsAtStart ? rawError('auth') : failure);
                pending.add(entry);
                // Armed first, so that this deadline settles before the one of
                // the library when both fall on the same millisecond.
                entry.timer = setTimeout(() => entry.finish(afterRefusal(rawError('timeout'))), sendTimeoutMs);

                // One handler for a send that fails at once and one that fails
                // later: both are mapped the same way, and both count a
                // refused login.
                const fail = err => {
                    const failure = rawErrorOf(err);
                    if (failure.kind === 'auth') {
                        refusals += 1;
                    }
                    entry.finish(afterRefusal(failure));
                };
                let sending;
                try {
                    sending = producer.send({
                        messages: [{ topic, key: Buffer.from(key, 'utf8'), value }],
                        acks,
                        compression,
                    });
                } catch (err) {
                    fail(err);
                    return;
                }
                sending.then(() => entry.finish(null), fail);
            });
        }

        return {
            async connect() {
                // A broker that never answers ends here, at the deadline of a
                // send, and not at the backstop of the notification producer.
                // A late answer is read by the race and dropped.
                const timeout = rawError('timeout');
                let timer;
                const deadline = new Promise((resolve, reject) => {
                    timer = setTimeout(() => reject(timeout), sendTimeoutMs);
                });
                try {
                    // Login and brokers only: a missing topic shows at the send.
                    await Promise.race([producer.metadata({ topics: [] }), deadline]);
                } catch (err) {
                    throw err === timeout ? err : rawErrorOf(err);
                } finally {
                    clearTimeout(timer);
                }
            },
            send,
            close() {
                if (!closing) {
                    closed = true;
                    for (const entry of [...pending]) {
                        entry.finish(rawError('closed'));
                    }
                    // A close that throws at once is a failed close like any other.
                    closing = Promise.resolve().then(() => producer.close(true)).catch(err => {
                        throw rawErrorOf(err);
                    });
                }
                return closing;
            },
        };
    }

    return { create };
}

const platformaticClient = createPlatformaticClient(lib);

module.exports = { createPlatformaticClient, platformaticClient };
