const { ProducerError } = require('./sendResult');

// A client must settle a send within sendTimeoutMs by itself. This margin is
// what the producer waits more before it rejects in the client's place.
const BACKSTOP_MARGIN_MS = 500;

// A client close can wait for a connect that never ends, so it gets a limit.
const CLOSE_LIMIT_MS = 2000;

/**
 * Enforces the result contract around any Kafka client: each send ends once,
 * with an ack or a ProducerError, and a client that breaks its duties cannot
 * hold the caller.
 */
class NotificationProducer {
    /**
     * @param {object} client - raw producer { connect, send, close }, each a
     *   promise
     * @param {object} options
     * @param {number} options.sendTimeoutMs - the deadline that the client owes
     *   for a send; it also bounds the connect
     * @param {object} options.log - werelogs logger
     */
    constructor(client, { sendTimeoutMs, log }) {
        this._client = client;
        this._sendTimeoutMs = sendTimeoutMs;
        this._log = log;
        this._state = 'idle';
        this._connectPromise = null;
        this._failure = null;
        this._closePromise = null;
        this._sends = new Set();
        this._closed = new Promise(resolve => {
            this._signalClosed = resolve;
        });
    }

    /**
     * A rejected connect is final: the producer keeps that failure, every
     * later connect gives it again and every send rejects with its kind and
     * code, so that the caller counts it. Close the producer and make a new
     * one to try again.
     *
     * @returns {Promise<undefined>} resolves when connected, or rejects with a
     *   ProducerError
     */
    async connect() {
        if (this._state === 'closed') {
            throw new ProducerError('closed');
        }
        if (!this._connectPromise) {
            this._state = 'connecting';
            this._connectPromise = this._connect().catch(err => {
                if (this._state === 'connecting') {
                    this._state = 'failed';
                    this._failure = err;
                }
                throw err;
            });
        }
        return await this._connectPromise;
    }

    async _connect() {
        let connecting;
        try {
            connecting = Promise.resolve(this._client.connect());
        } catch (err) {
            throw ProducerError.fromConnect(err);
        }
        // Made only now: a rejected promise that no race reads would be an
        // unhandled rejection when the producer is closed.
        const closedError = new ProducerError('closed');
        const closedFirst = this._closed.then(() => {
            throw closedError;
        });
        // A client connect that never settles must not hold the caller. A
        // late result of that connect is read and dropped by the race.
        const limitError = new ProducerError('connect');
        let timer;
        const limit = new Promise((resolve, reject) => {
            timer = setTimeout(() => {
                this._log.warn('notification client did not connect in time', {
                    sendTimeoutMs: this._sendTimeoutMs,
                });
                reject(limitError);
            }, this._sendTimeoutMs + BACKSTOP_MARGIN_MS);
        });
        try {
            await Promise.race([connecting, closedFirst, limit]);
        } catch (err) {
            throw err === closedError || err === limitError ? err : ProducerError.fromConnect(err);
        } finally {
            clearTimeout(timer);
        }
        if (this._state === 'closed') {
            throw new ProducerError('closed');
        }
        this._state = 'connected';
    }

    /**
     * The caller awaits connect() first: a send before it has resolved
     * rejects with kind closed, which the breaker does not count.
     *
     * @param {string} key - the message key
     * @param {Buffer} value - the message value
     * @returns {Promise<undefined>} resolves on the ack, or rejects with a
     *   ProducerError
     */
    send(key, value) {
        if (this._state === 'failed') {
            return Promise.reject(new ProducerError(this._failure.kind, this._failure.code));
        }
        if (this._state !== 'connected') {
            return Promise.reject(new ProducerError('closed'));
        }
        return new Promise((resolve, reject) => {
            const send = { done: false, timer: null };
            send.finish = err => {
                if (send.done) {
                    return;
                }
                send.done = true;
                clearTimeout(send.timer);
                if (err) {
                    reject(err);
                } else {
                    resolve();
                }
            };

            let sending;
            try {
                sending = Promise.resolve(this._client.send(key, value));
            } catch (err) {
                send.finish(ProducerError.fromSend(err));
                return;
            }
            this._sends.add(send);
            send.timer = setTimeout(() => {
                this._log.warn('notification client did not settle a send in time', {
                    sendTimeoutMs: this._sendTimeoutMs,
                });
                send.finish(new ProducerError('timeout'));
            }, this._sendTimeoutMs + BACKSTOP_MARGIN_MS);

            // The send counts as in flight until the client settles it or the
            // producer closes, also after the backstop has answered the caller.
            sending.then(() => {
                this._sends.delete(send);
                send.finish(null);
            }, err => {
                this._sends.delete(send);
                send.finish(ProducerError.fromSend(err));
            });
        });
    }

    inFlight() {
        return this._sends.size;
    }

    close() {
        if (!this._closePromise) {
            this._closePromise = this._close();
        }
        return this._closePromise;
    }

    async _close() {
        this._state = 'closed';
        this._signalClosed();
        for (const send of this._sends) {
            send.finish(new ProducerError('closed'));
        }
        // The producer has answered every caller and nobody sends on it any
        // more, so nothing counts as in flight after close, whatever the
        // client still holds.
        this._sends.clear();

        let timer;
        const limit = new Promise(resolve => {
            timer = setTimeout(() => resolve('limit'), CLOSE_LIMIT_MS);
        });
        try {
            const closing = Promise.resolve().then(() => this._client.close());
            if (await Promise.race([closing, limit]) === 'limit') {
                this._log.warn('notification client close did not finish', { reason: 'limit' });
            }
        } catch (err) {
            this._log.warn('notification client close failed', {
                reason: 'error',
                code: ProducerError.fromSend(err).code,
            });
        } finally {
            clearTimeout(timer);
        }
    }
}

NotificationProducer.BACKSTOP_MARGIN_MS = BACKSTOP_MARGIN_MS;
NotificationProducer.CLOSE_LIMIT_MS = CLOSE_LIMIT_MS;

module.exports = NotificationProducer;
