// A scripted Kafka client for the notification producer. Time is driven by
// the caller's sinon clock, so no test waits in real time.

function rawError(spec) {
    if (spec.error) {
        return spec.error;
    }
    const err = new Error(`fake client failure ${spec.kind || ''}`.trim());
    if (spec.kind) {
        err.kind = spec.kind;
    }
    return err;
}

function createFakeClient() {
    const state = {
        connectResult: 'ok',
        closeResult: 'ok',
        sends: [],
    };
    const producers = [];

    // Runs one scripted result and gives a promise for it.
    function play(result, { sendTimeoutMs, ackValue }) {
        if (result === 'ok' || result === 'ack') {
            return Promise.resolve(ackValue);
        }
        if (result === 'never') {
            return new Promise(() => {});
        }
        if (result === 'deadline') {
            return new Promise((resolve, reject) => setTimeout(
                () => reject(rawError({ kind: 'timeout' })), sendTimeoutMs));
        }
        if (result === 'refusedLogin') {
            return new Promise((resolve, reject) => setTimeout(
                () => reject(rawError({ kind: 'auth' })), sendTimeoutMs));
        }
        if (typeof result === 'string') {
            throw new Error(`fake client: unknown scripted result ${result}`);
        }
        if (result.ackAfterMs !== undefined) {
            return new Promise(resolve => setTimeout(() => resolve(ackValue), result.ackAfterMs));
        }
        if (result.throws) {
            throw result.throws;
        }
        return Promise.reject(rawError(result));
    }

    const client = {
        producers,
        create(record, opts) {
            const sendTimeoutMs = opts.sendTimeoutMs;
            const calls = { connect: 0, send: [], close: 0 };
            const producer = {
                calls,
                record,
                opts,
                connect() {
                    calls.connect += 1;
                    return play(state.connectResult, { sendTimeoutMs });
                },
                send(key, value) {
                    calls.send.push({ key, value });
                    const result = state.sends.length > 0 ? state.sends.shift() : 'ack';
                    return play(result, { sendTimeoutMs, ackValue: undefined });
                },
                close() {
                    calls.close += 1;
                    return play(state.closeResult, { sendTimeoutMs });
                },
            };
            producers.push(producer);
            return producer;
        },
        connectWith(result) {
            state.connectResult = result;
        },
        closeWith(result) {
            state.closeResult = result;
        },
        nextSends(results) {
            state.sends = [...results];
        },
    };
    return client;
}

module.exports = { createFakeClient };
