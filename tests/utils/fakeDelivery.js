'use strict';

const sinon = require('sinon');

const secret = 'p4ss';

/**
 * Builds the record that a fetch finds. It holds a secret, so that a test can
 * check that no log line holds it.
 *
 * @returns {Object} a destination record
 */
function buildRecord() {
    return {
        Name: 'destination1',
        AccountId: '123456789012',
        Type: 'kafka',
        Connection: { Brokers: ['broker.example:9093'], Topic: 'tenant-topic' },
        Auth: { Type: 'sasl', Sasl: { Username: 'tenant', Password: secret } },
    };
}

/**
 * Builds a fetch and a sender that do what a test says. A test changes
 * `onFetch` or `onSend` to make them fail or wait.
 *
 * @returns {Object} `fetchRecord`, `sender`, the `fetches` and `sends` they
 * received, and the `calls` of both and of `close`, in order
 */
function buildFakeDelivery() {
    const record = buildRecord();
    const delivery = {
        record,
        fetches: [],
        sends: [],
        calls: [],
        onFetch: async () => ({ found: true, record }),
        onSend: async () => undefined,
    };
    delivery.fetchRecord = async params => {
        delivery.fetches.push(params);
        return await delivery.onFetch(params);
    };
    delivery.sender = {
        send: async params => {
            delivery.sends.push(params);
            return await delivery.onSend(params);
        },
        close: sinon.spy(async () => {
            delivery.calls.push('sender.close');
        }),
    };
    return delivery;
}

module.exports = { buildFakeDelivery, buildRecord, secret };
