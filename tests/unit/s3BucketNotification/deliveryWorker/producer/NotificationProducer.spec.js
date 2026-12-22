const assert = require('assert');
const util = require('util');
const sinon = require('sinon');

const { createFakeClient } = require('../../../../utils/fakeNotificationProducerClient');
const { describeProducerContract, watch } = require('../../../../utils/notificationProducerContract');

// A logger of its own for each test: the shared dummy logger keeps its counts.
function newLogger() {
    return {
        trace: sinon.stub(),
        debug: sinon.stub(),
        info: sinon.stub(),
        warn: sinon.stub(),
        error: sinon.stub(),
    };
}

const SEND_TIMEOUT_MS = 10000;
let BACKSTOP_MS;
let CLOSE_LIMIT_MS;

describe('NotificationProducer', () => {
    let createProducer;
    let clock;
    let client;
    let log;
    let producers;

    // Lets the fake clock run and the promises that hang on it settle.
    async function wait(ms) {
        await clock.tickAsync(ms);
    }

    // The timers that the producer makes (the connect limit, the send
    // backstop and the close limit), found by their delay. A timer of another
    // test file of the process can land on the fake clock, so the whole clock
    // is not counted. The timers of the fake client use the send timeout, not
    // these delays.
    function ownTimers() {
        const delays = [SEND_TIMEOUT_MS + BACKSTOP_MS, CLOSE_LIMIT_MS];
        return Object.values(clock.timers || {}).filter(timer => delays.includes(timer.delay));
    }

    function build(record) {
        const producer = createProducer(record || { topic: 'tenant-topic' }, {
            client,
            sendTimeoutMs: SEND_TIMEOUT_MS,
            log,
        });
        producers.push(producer);
        return producer;
    }

    async function connected(record) {
        const producer = build(record);
        await producer.connect();
        return producer;
    }

    async function cleanup() {
        const open = producers || [];
        producers = [];
        // The clock runs, so that a close that hangs reaches its limit.
        const closing = Promise.allSettled(open.map(producer => producer.close()));
        if (clock) {
            await clock.tickAsync(CLOSE_LIMIT_MS + 1);
        }
        await closing;
        if (clock) {
            clock.restore();
            clock = null;
        }
        sinon.restore();
    }

    before(() => {
        ({
            createProducer,
            BACKSTOP_MARGIN_MS: BACKSTOP_MS,
            CLOSE_LIMIT_MS,
        } = require('../../../../../extensions/s3BucketNotification/deliveryWorker/producer'));
    });

    beforeEach(async () => {
        await cleanup();
        clock = sinon.useFakeTimers();
        client = createFakeClient();
        log = newLogger();
    });

    afterEach(cleanup);

    describeProducerContract('fake client', {
        waitMs: ms => wait(ms),
        scenarios: (() => {
            // Each scenario builds its own client, so none reads what another left.
            function scenario(setup, extra) {
                return async () => {
                    const own = createFakeClient();
                    setup(own);
                    const producer = createProducer({ topic: 'tenant-topic' }, {
                        client: own,
                        sendTimeoutMs: SEND_TIMEOUT_MS,
                        log: newLogger(),
                    });
                    return Object.assign({
                        producer, key: 'key', value: Buffer.from('value'), sendTimeoutMs: SEND_TIMEOUT_MS,
                    }, extra);
                };
            }
            return {
                ack: scenario(() => {}),
                hang: scenario(own => own.nextSends(['deadline'])),
                refusedLoginAtConnect: scenario(own => own.connectWith({ kind: 'auth' })),
                refusedLoginDuringSend: scenario(own => own.nextSends(['refusedLogin'])),
                connectRefused: scenario(own => own.connectWith({ kind: 'connect' })),
                tooLarge: scenario(own => own.nextSends([{ kind: 'too_large' }])),
                topicMissing: scenario(own => own.nextSends([{ kind: 'topic_missing' }])),
                forbidden: scenario(own => own.nextSends([{ kind: 'authz' }])),
            };
        })(),
    });

    describe('create', () => {
        it('should refuse a send timeout that is not a positive finite number', () => {
            [0, -1, NaN, Infinity, undefined, '10000'].forEach(sendTimeoutMs => {
                assert.throws(() => createProducer({ topic: 't' }, { client, sendTimeoutMs, log }),
                    { name: 'TypeError' }, `sendTimeoutMs ${String(sendTimeoutMs)}`);
            });
            assert.strictEqual(client.producers.length, 0);
        });
    });

    describe('connect', () => {
        it('should give kind connect to a failed connect', async () => {
            client.connectWith({ kind: 'timeout' });
            const first = build();
            const firstOutcome = watch(first.connect());
            await wait(1);
            assert.strictEqual(firstOutcome.error.kind, 'connect');

            client.connectWith({ error: new Error('no kind here') });
            const second = build();
            const secondOutcome = watch(second.connect());
            await wait(1);
            assert.strictEqual(secondOutcome.error.kind, 'connect');
        });

        it('should not leave a rejection unhandled when connect throws', async () => {
            const unhandled = sinon.spy();
            process.once('unhandledRejection', unhandled);
            try {
                client.connectWith({ throws: new Error('boom') });
                const producer = build();
                const outcome = watch(producer.connect());
                await wait(1);
                assert.strictEqual(outcome.error.kind, 'connect');
                await producer.close();
                await wait(1);
                assert.strictEqual(unhandled.called, false);
            } finally {
                process.removeListener('unhandledRejection', unhandled);
            }
        });

        it('should refuse a connect after close', async () => {
            const producer = build();
            await producer.close();
            const outcome = watch(producer.connect());
            await wait(1);
            assert.strictEqual(outcome.error.kind, 'closed');
            assert.strictEqual(client.producers[0].calls.connect, 0);
            const sent = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(sent.error.kind, 'closed');
            assert.strictEqual(client.producers[0].calls.send.length, 0);
        });

        it('should reach the client once for two connects', async () => {
            const producer = build();
            await Promise.all([producer.connect(), producer.connect()]);
            await producer.connect();
            assert.strictEqual(client.producers[0].calls.connect, 1);
        });

        it('should give the client the record and the options', () => {
            const record = { topic: 'tenant-topic', brokers: ['b1'] };
            build(record);
            assert.strictEqual(client.producers[0].record, record);
            assert.strictEqual(client.producers[0].opts.sendTimeoutMs, SEND_TIMEOUT_MS);
            assert.strictEqual(client.producers[0].opts.log, log);
        });

        it('should reject a send with the failure of a connect that failed', async () => {
            const raw = new Error('no broker');
            raw.kind = 'auth';
            raw.code = 'SASL_AUTH';
            client.connectWith({ error: raw });
            const producer = build();
            const connectOutcome = watch(producer.connect());
            await wait(1);
            assert.strictEqual(connectOutcome.error.kind, 'auth');
            const sendOutcome = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(sendOutcome.error.kind, 'auth');
            assert.strictEqual(sendOutcome.error.code, 'SASL_AUTH');
            assert.strictEqual(client.producers[0].calls.send.length, 0);
            const again = watch(producer.connect());
            await wait(1);
            assert.strictEqual(again.error.kind, 'auth');
            assert.strictEqual(client.producers[0].calls.connect, 1);
        });

        it('should refuse a send with kind closed after a failed connect is closed', async () => {
            client.connectWith({ kind: 'connect' });
            const producer = build();
            const connectOutcome = watch(producer.connect());
            await wait(1);
            assert.strictEqual(connectOutcome.error.kind, 'connect');
            await producer.close();
            const sendOutcome = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(sendOutcome.error.kind, 'closed');
        });

        describe('limit', () => {
            // Read when a test runs: the backstop is loaded in before().
            const limitMs = () => SEND_TIMEOUT_MS + BACKSTOP_MS;
            let unhandled;

            // A client whose connect settles when the test says so.
            function controlledClient() {
                const control = {};
                const inner = {
                    connect: () => new Promise((resolve, reject) => {
                        control.resolve = resolve;
                        control.reject = reject;
                    }),
                    send: () => Promise.resolve(),
                    close: () => Promise.resolve(),
                };
                control.client = { create: () => inner };
                return control;
            }

            function buildWith(control) {
                const producer = createProducer({ topic: 'tenant-topic' }, {
                    client: control.client,
                    sendTimeoutMs: SEND_TIMEOUT_MS,
                    log,
                });
                producers.push(producer);
                return producer;
            }

            beforeEach(() => {
                unhandled = sinon.spy();
                process.on('unhandledRejection', unhandled);
            });

            afterEach(() => {
                process.removeListener('unhandledRejection', unhandled);
            });

            it('should reject a connect that never settles at the limit', async () => {
                client.connectWith('never');
                const producer = build();
                const outcome = watch(producer.connect());
                await wait(limitMs() - 1);
                assert.strictEqual(outcome.settled, false);
                await wait(1);
                assert.strictEqual(outcome.settled, true);
                assert.strictEqual(outcome.error.name, 'ProducerError');
                assert.strictEqual(outcome.error.kind, 'connect');
                assert.strictEqual(outcome.error.code, undefined);
                assert.strictEqual(log.warn.callCount, 1);
                await wait(limitMs());
                assert.strictEqual(log.warn.callCount, 1);
            });

            it('should reject each send with kind connect after the limit', async () => {
                client.connectWith('never');
                const producer = build();
                watch(producer.connect());
                await wait(limitMs());
                const sent = watch(producer.send('k', Buffer.from('v')));
                await wait(1);
                assert.strictEqual(sent.error.kind, 'connect');
                assert.strictEqual(client.producers[0].calls.send.length, 0);
                const again = watch(producer.connect());
                await wait(1);
                assert.strictEqual(again.error.kind, 'connect');
                assert.strictEqual(client.producers[0].calls.connect, 1);
            });

            it('should change nothing when the connect resolves after the limit', async () => {
                const control = controlledClient();
                const producer = buildWith(control);
                const outcome = watch(producer.connect());
                await wait(limitMs());
                assert.strictEqual(outcome.error.kind, 'connect');
                control.resolve();
                await wait(1);
                const sent = watch(producer.send('k', Buffer.from('v')));
                await wait(1);
                assert.strictEqual(sent.error.kind, 'connect');
                assert.strictEqual(log.warn.callCount, 1);
                assert.strictEqual(unhandled.called, false);
            });

            it('should change nothing when the connect rejects after the limit', async () => {
                const control = controlledClient();
                const producer = buildWith(control);
                const outcome = watch(producer.connect());
                await wait(limitMs());
                assert.strictEqual(outcome.error.kind, 'connect');
                const raw = new Error('late');
                raw.kind = 'auth';
                control.reject(raw);
                await wait(1);
                const sent = watch(producer.send('k', Buffer.from('v')));
                await wait(1);
                assert.strictEqual(sent.error.kind, 'connect');
                assert.strictEqual(log.warn.callCount, 1);
                assert.strictEqual(unhandled.called, false);
            });

            it('should hold no timer after a connect that succeeds', async () => {
                const producer = build();
                await producer.connect();
                // ownTimers() finds the limit by its delay, so a timer of
                // another test file on the fake clock does not count. A
                // timer that stays and does nothing when it fires shows here
                // and not in the warning below.
                assert.strictEqual(ownTimers().length, 0);
                await wait(limitMs() + 1000);
                assert.strictEqual(log.warn.callCount, 0);
                const sent = watch(producer.send('k', Buffer.from('v')));
                await wait(1);
                assert.strictEqual(sent.error, undefined);
            });

            it('should hold no timer after a connect that fails', async () => {
                client.connectWith({ kind: 'connect' });
                const producer = build();
                const outcome = watch(producer.connect());
                await wait(1);
                assert.strictEqual(outcome.error.kind, 'connect');
                assert.strictEqual(ownTimers().length, 0);
                await wait(limitMs() + 1000);
                assert.strictEqual(log.warn.callCount, 0);
            });

            it('should reject a connect as closed when close comes first', async () => {
                client.connectWith('never');
                const producer = build();
                const outcome = watch(producer.connect());
                await wait(1);
                await producer.close();
                await wait(1);
                assert.strictEqual(outcome.error.kind, 'closed');
                // The limit of the close settles a race that is over, so no
                // behavior shows that it was not cleared.
                assert.strictEqual(ownTimers().length, 0);
                await wait(limitMs() + 1000);
                assert.strictEqual(log.warn.callCount, 0);
            });
        });

        it('should give kind connect when the client cannot be created', () => {
            const failing = { create: () => { throw new Error('bad record p4ss'); } };
            assert.throws(
                () => createProducer({ topic: 't' }, { client: failing, sendTimeoutMs: 1, log }),
                err => err.name === 'ProducerError' && err.kind === 'connect' &&
                    !err.message.includes('p4ss'));
        });
    });

    describe('send', () => {
        it('should reject at the backstop when the client never settles', async () => {
            const producer = await connected();
            client.nextSends(['never']);
            const outcome = watch(producer.send('k', Buffer.from('v')));
            await wait(SEND_TIMEOUT_MS);
            assert.strictEqual(outcome.settled, false);
            await wait(BACKSTOP_MS);
            assert.strictEqual(outcome.settled, true);
            assert.strictEqual(outcome.error.kind, 'timeout');
            assert.strictEqual(log.warn.callCount, 1);
            assert.strictEqual(producer.inFlight(), 1);
        });

        it('should give each send its own deadline', async () => {
            const producer = await connected();
            client.nextSends(['never', 'never']);
            const first = watch(producer.send('k', Buffer.from('v')));
            await wait(5000);
            const second = watch(producer.send('k', Buffer.from('v')));
            await wait(SEND_TIMEOUT_MS + BACKSTOP_MS - 5000);
            assert.strictEqual(first.settled, true);
            assert.strictEqual(second.settled, false);
            await wait(5000);
            assert.strictEqual(second.settled, true);
        });

        it('should drop a late result', async () => {
            const producer = await connected();
            client.nextSends([{ ackAfterMs: SEND_TIMEOUT_MS + BACKSTOP_MS + 1000 }]);
            const outcome = watch(producer.send('k', Buffer.from('v')));
            await wait(SEND_TIMEOUT_MS + BACKSTOP_MS);
            assert.strictEqual(outcome.error.kind, 'timeout');
            assert.strictEqual(producer.inFlight(), 1);
            await wait(1000);
            assert.strictEqual(outcome.error.kind, 'timeout');
            assert.strictEqual(log.warn.callCount, 1);
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should treat a send that throws as a rejection', async () => {
            const unhandled = sinon.spy();
            process.once('unhandledRejection', unhandled);
            try {
                const producer = await connected();
                client.nextSends([{ throws: new Error('boom') }]);
                const outcome = watch(producer.send('k', Buffer.from('v')));
                await wait(1);
                assert.strictEqual(outcome.error.kind, 'unknown');
                assert.strictEqual(producer.inFlight(), 0);
                await wait(1);
                assert.strictEqual(unhandled.called, false);
            } finally {
                process.removeListener('unhandledRejection', unhandled);
            }
        });

        it('should give the client the key and the value', async () => {
            const producer = await connected();
            const value = Buffer.from('value');
            await producer.send('the-key', value);
            const { calls } = client.producers[0];
            assert.strictEqual(calls.send.length, 1);
            assert.strictEqual(calls.send[0].key, 'the-key');
            assert.strictEqual(calls.send[0].value, value);
        });

        it('should not warn or hold a timer after an ack', async () => {
            const producer = await connected();
            await producer.send('k', Buffer.from('v'));
            assert.strictEqual(ownTimers().length, 0);
            await wait(SEND_TIMEOUT_MS + BACKSTOP_MS + 1000);
            assert.strictEqual(log.warn.callCount, 0);
        });

        it('should not warn or hold a timer after a failed send or a refused login', async () => {
            const producer = await connected();
            client.nextSends([{ kind: 'too_large' }]);
            const outcome = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(outcome.error.kind, 'too_large');
            assert.strictEqual(ownTimers().length, 0);
            client.nextSends(['refusedLogin']);
            const refused = watch(producer.send('k', Buffer.from('v')));
            await wait(SEND_TIMEOUT_MS);
            assert.strictEqual(refused.error.kind, 'auth');
            assert.strictEqual(ownTimers().length, 0);
            await wait(SEND_TIMEOUT_MS + BACKSTOP_MS + 1000);
            assert.strictEqual(log.warn.callCount, 0);
        });

        it('should refuse a send before the connect', async () => {
            const producer = build();
            const outcome = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(outcome.error.kind, 'closed');
            assert.strictEqual(client.producers[0].calls.send.length, 0);
        });

        it('should refuse a send while the connect is pending', async () => {
            client.connectWith('never');
            const producer = build();
            watch(producer.connect());
            await wait(1);
            const outcome = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(outcome.error.kind, 'closed');
            assert.strictEqual(client.producers[0].calls.send.length, 0);
        });

        it('should refuse a send after close', async () => {
            const producer = await connected();
            await producer.close();
            const outcome = watch(producer.send('k', Buffer.from('v')));
            await wait(1);
            assert.strictEqual(outcome.error.kind, 'closed');
            assert.strictEqual(client.producers[0].calls.send.length, 0);
        });
    });

    describe('close', () => {
        it('should reject what is pending at close', async () => {
            const connecting = build();
            client.connectWith('never');
            const connectOutcome = watch(connecting.connect());
            await wait(1);

            client.connectWith('ok');
            const producer = await connected();
            client.nextSends(['never', 'never']);
            const sends = [
                watch(producer.send('k', Buffer.from('v'))),
                watch(producer.send('k', Buffer.from('v'))),
            ];
            await wait(1);
            await Promise.all([connecting.close(), producer.close()]);
            assert.strictEqual(connectOutcome.error.kind, 'closed');
            sends.forEach(outcome => assert.strictEqual(outcome.error.kind, 'closed'));
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should give the same promise to a second close', async () => {
            const producer = await connected();
            assert.strictEqual(producer.close(), producer.close());
            await producer.close();
            assert.strictEqual(client.producers[0].calls.close, 1);
        });

        [
            ['rejects', { kind: 'unknown' }],
            ['throws', { throws: new Error('close boom') }],
            ['hangs', 'never'],
        ].forEach(([name, result]) => {
            it(`should close when the client close ${name}`, async () => {
                const producer = await connected();
                client.closeWith(result);
                const outcome = watch(producer.close());
                await wait(CLOSE_LIMIT_MS);
                assert.strictEqual(outcome.settled, true);
                assert.strictEqual(outcome.error, undefined);
                assert.strictEqual(log.warn.callCount, 1);
            });
        });
    });

    describe('secrets', () => {
        it('should keep the secrets out of logs and errors', async () => {
            const record = { topic: 't', auth: { username: 'bob', password: 'p4ss' } };
            const raw = new Error(`bad login ${JSON.stringify(record)}`);
            raw.code = 'SASL';
            const seen = [];
            const producer = await connected(record);

            client.nextSends([{ error: raw }, { error: raw }, 'never']);
            const first = watch(producer.send('k', Buffer.from('v')));
            const second = watch(producer.send('k', Buffer.from('v')));
            const third = watch(producer.send('k', Buffer.from('v')));
            await wait(SEND_TIMEOUT_MS + BACKSTOP_MS);
            client.closeWith({ error: raw });
            await producer.close();

            const failing = build(record);
            client.connectWith({ error: raw });
            const connectOutcome = watch(failing.connect());
            await wait(1);

            [first, second, third, connectOutcome].forEach(outcome => seen.push(outcome.error));
            seen.forEach(err => {
                assert(err, 'each call must fail');
                assert.strictEqual(err.cause, undefined);
                assert.strictEqual(util.inspect(err, { depth: null }).includes('p4ss'), false);
                assert.strictEqual(`${err.message} ${err.stack}`.includes('p4ss'), false);
            });
            const logged = ['trace', 'debug', 'info', 'warn', 'error'].map(level => log[level].args);
            assert.strictEqual(util.inspect(logged, { depth: null }).includes('p4ss'), false);
            assert(log.warn.callCount > 0);
        });
    });
});
