const assert = require('assert');
const util = require('util');

describe('notification producer sendResult', () => {
    let sendResult;

    before(() => {
        sendResult = require(
            '../../../../../extensions/s3BucketNotification/deliveryWorker/producer/sendResult');
    });

    it('should give a class and an input to every kind', () => {
        const { KINDS, dropClassOf, outcomeOf } = sendResult;
        const table = {
            timeout: ['endpoint_unreachable', 'timeout'],
            connect: ['endpoint_unreachable', 'failed_connect'],
            retriable: ['endpoint_unreachable', 'error'],
            unknown: ['endpoint_unreachable', 'error'],
            auth: ['endpoint_auth', 'refused_login'],
            authz: ['endpoint_forbidden', 'error'],
            // eslint-disable-next-line camelcase
            topic_missing: ['endpoint_topic_missing', 'error'],
            // eslint-disable-next-line camelcase
            too_large: ['message_permanent', 'bad_event'],
            closed: [null, 'closed'],
        };
        assert.deepStrictEqual([...KINDS].sort(), Object.keys(table).sort());
        Object.keys(table).forEach(kind => {
            assert.strictEqual(dropClassOf(kind), table[kind][0], `class of ${kind}`);
            assert.strictEqual(outcomeOf(kind), table[kind][1], `input of ${kind}`);
        });
    });

    it('should keep the kind and the code but not the raw error', () => {
        const raw = new Error('login failed for user bob password p4ss');
        raw.code = 'SASL_AUTH';
        const err = sendResult.ProducerError.fromSend(raw);
        assert(err instanceof Error);
        assert.strictEqual(err.name, 'ProducerError');
        assert.strictEqual(err.kind, 'unknown');
        assert.strictEqual(err.code, 'SASL_AUTH');
        assert.strictEqual(err.cause, undefined);
        assert.strictEqual(err.message.includes('p4ss'), false);
        assert.strictEqual(err.message.includes('bob'), false);
        assert.strictEqual(util.inspect(err, { depth: null }).includes('p4ss'), false);
    });

    it('should drop a code that is not a short label', () => {
        const { ProducerError } = sendResult;
        const raw = new Error('x');
        raw.code = 'login failed p4ss';
        assert.strictEqual('code' in ProducerError.fromSend(raw), false);
        raw.code = 'x'.repeat(65);
        assert.strictEqual('code' in ProducerError.fromSend(raw), false);
        raw.code = 'login failed p4ss';
        assert.strictEqual('code' in ProducerError.fromConnect(raw), false);
        raw.code = 'ECONNREFUSED';
        assert.strictEqual(ProducerError.fromSend(raw).code, 'ECONNREFUSED');
        raw.code = -195;
        assert.strictEqual(ProducerError.fromSend(raw).code, -195);
    });

    it('should not let a client say closed, only the producer does', () => {
        const { ProducerError } = sendResult;
        assert.strictEqual(ProducerError.fromSend({ kind: 'closed' }).kind, 'unknown');
        assert.strictEqual(ProducerError.fromSend({ kind: 'timeout' }).kind, 'timeout');
        assert.strictEqual(new ProducerError('closed').kind, 'closed');
    });
});
