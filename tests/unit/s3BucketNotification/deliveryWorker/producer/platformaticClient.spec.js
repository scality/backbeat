const assert = require('assert');
const util = require('util');
const sinon = require('sinon');

const { watch } = require('../../../../utils/notificationProducerContract');

const SEND_TIMEOUT_MS = 5000;
// The real one: the fake clock replaces the global during a test.
const realSetImmediate = setImmediate;

// The real classes of the library, so that the tests follow its error trees.
// Loaded when the tests run, so that a missing package fails these tests only.
let lib;

function newLogger() {
    return {
        trace: sinon.stub(),
        debug: sinon.stub(),
        info: sinon.stub(),
        warn: sinon.stub(),
        error: sinon.stub(),
    };
}

function recordOf(overrides) {
    return Object.assign({
        Name: 'dest-a',
        Type: 'kafka',
        Connection: {
            Brokers: ['kafka.example.com:9092'],
            Topic: 'events',
            RequiredAcks: -1,
            CompressionType: 'none',
        },
        Auth: { Type: 'sasl_plaintext', Sasl: { Mechanism: 'PLAIN', Username: 'user-a', Password: 'p4ss' } },
    }, overrides);
}

// A stand-in for the producer of the library: each send waits for the test.
function createFakeLibrary({ protocolLogOn }) {
    const made = [];
    class Producer {
        constructor(options) {
            this.options = options;
            this.sends = [];
            this.metadataCalls = [];
            this.metadataResult = () => Promise.resolve({});
            this.closes = [];
            made.push(this);
        }

        // The ack of a test, if it set one, is armed here, after the timer of
        // the client, as the ack timer of the library is.
        send(args) {
            return new Promise((resolve, reject) => {
                this.sends.push({ args, resolve, reject });
                const { ack } = this;
                if (ack) {
                    setTimeout(() => (ack.fail ? reject(ack.fail) : resolve()), ack.at);
                }
            });
        }

        metadata(args) {
            this.metadataCalls.push(args);
            return this.metadataResult();
        }

        close(force) {
            this.closes.push(force);
            return Promise.resolve();
        }
    }
    return { Producer, loggers: { protocol: { enabled: protocolLogOn } }, made };
}

describe('platformaticClient', () => {
    let createPlatformaticClient;
    let createProducer;
    let producerOptionsOf;
    let protocolLogWasOn;
    let clock;
    let library;
    let log;
    let raws;

    before(() => {
        // eslint-disable-next-line import/no-unresolved
        lib = require('@platformatic/kafka');
        // Loading the client module turns the protocol log of the library off
        // for the whole process, so the setting is put back in after.
        protocolLogWasOn = lib.loggers.protocol.enabled;
        ({ producerOptionsOf } = require(
            '../../../../../extensions/s3BucketNotification/deliveryWorker/producer/platformaticMapping'));
        ({ createProducer } = require(
            '../../../../../extensions/s3BucketNotification/deliveryWorker/producer'));
        ({ createPlatformaticClient } = require(
            '../../../../../extensions/s3BucketNotification/deliveryWorker/producer/platformaticClient'));
    });

    after(() => {
        if (lib) {
            lib.loggers.protocol.enabled = protocolLogWasOn;
        }
    });

    // The timers that the client holds, found by their delay. A timer of
    // another test file of the process can land on the fake clock, so the
    // whole clock is not counted.
    function ownTimers() {
        return Object.values(clock.timers || {}).filter(timer => timer.delay === SEND_TIMEOUT_MS);
    }

    // The raw producer that the client gives, with the library producer under it.
    function create(record, { protocolLogOn = false } = {}) {
        library = createFakeLibrary({ protocolLogOn });
        const client = createPlatformaticClient({ Producer: library.Producer, loggers: library.loggers });
        const raw = client.create(record || recordOf(), { sendTimeoutMs: SEND_TIMEOUT_MS, log });
        raws.push(raw);
        return { raw, lib: library.made[library.made.length - 1], client };
    }

    beforeEach(() => {
        clock = sinon.useFakeTimers();
        log = newLogger();
        raws = [];
    });

    afterEach(async () => {
        for (const raw of raws) {
            await raw.close().catch(() => {});
        }
        raws = [];
        clock.restore();
        sinon.restore();
    });

    describe('send arguments', () => {
        [
            { acks: 0, compression: 'gzip' },
            { acks: 1, compression: 'none' },
        ].forEach(({ acks, compression }) => {
            it(`should pass acks ${acks} and compression ${compression} of the record`, () => {
                const record = recordOf();
                record.Connection.RequiredAcks = acks;
                record.Connection.CompressionType = compression;
                const { raw, lib: producer } = create(record);
                watch(raw.send('key', Buffer.from('value')));
                assert.strictEqual(producer.sends.length, 1);
                assert.deepStrictEqual(producer.sends[0].args, {
                    messages: [{ topic: 'events', key: Buffer.from('key'), value: Buffer.from('value') }],
                    acks,
                    compression,
                });
            });
        });

        it('should ask for all acks when the record has none', () => {
            const record = recordOf();
            delete record.Connection.RequiredAcks;
            const { raw, lib: producer } = create(record);
            watch(raw.send('key', Buffer.from('value')));
            assert.strictEqual(producer.sends[0].args.acks, -1);
        });

        it('should give kind unknown to a send that throws at once, and leave no timer', async () => {
            const { raw, lib: producer } = create();
            producer.send = () => {
                throw new Error('p4ss');
            };
            await assert.rejects(raw.send('key', Buffer.from('value')), { kind: 'unknown' });
            assert.strictEqual(ownTimers().length, 0);
        });

        // An error whose cause cannot be read, as a broken library could give.
        const unreadable = () => Object.defineProperty(new Error('p4ss'), 'cause', {
            get() {
                throw new Error('p4ss');
            },
        });

        [
            {
                call: 'a send that throws at once',
                run: (raw, producer) => {
                    Object.assign(producer, {
                        send: () => {
                            throw unreadable();
                        },
                    });
                    return raw.send('key', Buffer.from('value'));
                },
            },
            {
                call: 'a send that rejects',
                run: (raw, producer) => {
                    const outcome = raw.send('key', Buffer.from('value'));
                    producer.sends[0].reject(unreadable());
                    return outcome;
                },
            },
            {
                call: 'a connect that rejects',
                run: (raw, producer) => {
                    Object.assign(producer, { metadataResult: () => Promise.reject(unreadable()) });
                    return raw.connect();
                },
            },
            {
                call: 'a close that throws at once',
                run: (raw, producer) => {
                    Object.assign(producer, {
                        close: () => {
                            throw unreadable();
                        },
                    });
                    return raw.close();
                },
            },
        ].forEach(({ call, run }) => {
            it(`should give kind unknown, with no text, when ${call} gives an unreadable error`,
                async () => {
                    const { raw, lib: producer } = create();
                    const failure = await run(raw, producer).catch(err => err);
                    assert.strictEqual(failure.kind, 'unknown');
                    assert(!failure.message.includes('p4ss'));
                    assert.strictEqual(ownTimers().length, 0);
                });
        });

        it('should give the library producer the options of the record', () => {
            const record = recordOf();
            const { lib: producer } = create(record);
            assert.deepStrictEqual(producer.options, producerOptionsOf(record, { sendTimeoutMs: SEND_TIMEOUT_MS }));
        });

        it('should send the key as UTF-8 bytes', () => {
            const { raw, lib: producer } = create();
            watch(raw.send('clé/ü✓', Buffer.from('value')));
            const key = producer.sends[0].args.messages[0].key;
            assert(Buffer.isBuffer(key));
            assert.strictEqual(key.toString('hex'), '636cc3a92fc3bce29c93');
        });

        it('should refuse a record that its auth type does not allow when it creates', () => {
            const record = recordOf({
                Auth: { Type: 'sasl_ssl', Sasl: { Mechanism: 'GSSAPI', Username: 'u', Password: 'p4ss' } },
            });
            assert.throws(() => create(record), err => !err.message.includes('p4ss'));
            assert.strictEqual(library.made.length, 0);
        });
    });

    describe('connect', () => {
        it('should read the metadata of no topic to log in', async () => {
            const { raw, lib: producer } = create();
            await raw.connect();
            assert.deepStrictEqual(producer.metadataCalls, [{ topics: [] }]);
        });

        it('should give a refused login its kind', async () => {
            const { raw, lib: producer } = create();
            producer.metadataResult = () => Promise.reject(
                new lib.MultipleErrors('Metadata failed', [new lib.ProtocolError('SASL_AUTHENTICATION_FAILED')]));
            await assert.rejects(raw.connect(), { kind: 'auth', code: 'SASL_AUTHENTICATION_FAILED' });
        });
    });

    describe('connect deadline', () => {
        it('should give kind timeout at the send timeout to a connect that never answers', async () => {
            const { raw, lib: producer } = create();
            producer.metadataResult = () => new Promise(() => {});
            const outcome = watch(raw.connect());
            await clock.tickAsync(SEND_TIMEOUT_MS - 1);
            assert.strictEqual(outcome.settled, false);
            await clock.tickAsync(1);
            assert.strictEqual(outcome.error.kind, 'timeout');
        });

        it('should leave no timer after a connect that answers', async () => {
            const { raw } = create();
            await raw.connect();
            assert.strictEqual(ownTimers().length, 0);
        });

        it('should drop an answer that comes after the deadline, with no unhandled rejection', async () => {
            const unhandled = sinon.spy();
            process.on('unhandledRejection', unhandled);
            try {
                const { raw, lib: producer } = create();
                let fail;
                producer.metadataResult = () => new Promise((resolve, reject) => {
                    fail = reject;
                });
                const outcome = watch(raw.connect());
                await clock.tickAsync(SEND_TIMEOUT_MS);
                assert.strictEqual(outcome.error.kind, 'timeout');
                fail(new lib.NetworkError('Connection closed'));
                await clock.tickAsync(10);
                await new Promise(resolve => realSetImmediate(resolve));
                assert.strictEqual(outcome.error.kind, 'timeout');
                assert.strictEqual(unhandled.called, false);
            } finally {
                process.removeListener('unhandledRejection', unhandled);
            }
        });

        it('should give kind connect and no warning through the notification producer', async () => {
            library = createFakeLibrary({ protocolLogOn: false });
            const client = createPlatformaticClient(library);
            const producer = createProducer(recordOf(), { client, sendTimeoutMs: SEND_TIMEOUT_MS, log });
            raws.push(producer);
            library.made[0].metadataResult = () => new Promise(() => {});
            const outcome = watch(producer.connect());
            await clock.tickAsync(SEND_TIMEOUT_MS + 1000);
            assert.strictEqual(outcome.error.kind, 'connect');
            assert.strictEqual(log.warn.callCount, 0);
        });
    });

    describe('send deadline', () => {
        function sendWithAck(raw, producer, ack) {
            Object.assign(producer, { ack });
            return watch(raw.send('key', Buffer.from('value')));
        }

        it('should resolve an ack one millisecond before the deadline', async () => {
            const { raw, lib: producer } = create();
            const outcome = sendWithAck(raw, producer, { at: SEND_TIMEOUT_MS - 1 });
            // The deadline is still to come, so a timer that was not cleared
            // shows here.
            await clock.tickAsync(SEND_TIMEOUT_MS - 1);
            assert.strictEqual(outcome.settled, true);
            assert.strictEqual(outcome.error, undefined);
            assert.strictEqual(ownTimers().length, 0);
            await clock.tickAsync(11);
            assert.strictEqual(outcome.error, undefined);
        });

        it('should give kind timeout to an ack at the deadline', async () => {
            const { raw, lib: producer } = create();
            const outcome = sendWithAck(raw, producer, { at: SEND_TIMEOUT_MS });
            await clock.tickAsync(SEND_TIMEOUT_MS + 10);
            assert.strictEqual(outcome.error.kind, 'timeout');
        });

        it('should drop a rejection that comes after the deadline', async () => {
            const { raw, lib: producer } = create();
            const outcome = sendWithAck(raw, producer, {
                at: SEND_TIMEOUT_MS + 5,
                fail: new lib.MultipleErrors('late', [new lib.ProtocolError('MESSAGE_TOO_LARGE')]),
            });
            await clock.tickAsync(SEND_TIMEOUT_MS + 10);
            assert.strictEqual(outcome.error.kind, 'timeout');
        });
    });

    describe('refused login during a send', () => {
        const refusal = () => new lib.MultipleErrors('Producing messages failed',
            [new lib.ProtocolError('SASL_AUTHENTICATION_FAILED')]);

        function sendOf(raw) {
            return watch(raw.send('key', Buffer.from('value')));
        }

        it('should give kind auth at the deadline after a refusal of another send of this producer', async () => {
            const { raw, lib: producer } = create();
            const first = sendOf(raw);
            await clock.tickAsync(SEND_TIMEOUT_MS / 2);
            const second = sendOf(raw);
            producer.sends[1].reject(refusal());
            await clock.tickAsync(0);
            assert.strictEqual(second.error.kind, 'auth');
            // Only the deadline of the first send is left.
            assert.strictEqual(ownTimers().length, 1);
            await clock.tickAsync(SEND_TIMEOUT_MS);
            assert.strictEqual(first.error.kind, 'auth');
        });

        it('should give kind auth to a library timeout after a refusal of this producer', async () => {
            const { raw, lib: producer } = create();
            const first = sendOf(raw);
            const second = sendOf(raw);
            await clock.tickAsync(SEND_TIMEOUT_MS / 4);
            producer.sends[1].reject(refusal());
            await clock.tickAsync(SEND_TIMEOUT_MS / 4);
            producer.sends[0].reject(new lib.TimeoutError('Request timed out'));
            await clock.tickAsync(0);
            assert.strictEqual(second.error.kind, 'auth');
            assert.strictEqual(first.error.kind, 'auth');
            assert.strictEqual(ownTimers().length, 0);
        });

        it('should give kind timeout when the refusal is of another producer', async () => {
            const { raw } = create();
            const first = sendOf(raw);
            const other = create();
            const second = sendOf(other.raw);
            other.lib.sends[0].reject(refusal());
            await clock.tickAsync(SEND_TIMEOUT_MS + 10);
            assert.strictEqual(second.error.kind, 'auth');
            assert.strictEqual(first.error.kind, 'timeout');
        });

        it('should count a refusal that the library throws at once', async () => {
            const { raw, lib: producer } = create();
            const first = sendOf(raw);
            const send = producer.send.bind(producer);
            producer.send = () => {
                producer.send = send;
                throw refusal();
            };
            const second = sendOf(raw);
            await clock.tickAsync(0);
            assert.strictEqual(second.error.kind, 'auth');
            await clock.tickAsync(SEND_TIMEOUT_MS + 10);
            assert.strictEqual(first.error.kind, 'auth');
        });

        it('should give kind timeout when the refusal came before the send began', async () => {
            const { raw, lib: producer } = create();
            const early = sendOf(raw);
            producer.sends[0].reject(refusal());
            await clock.tickAsync(0);
            assert.strictEqual(early.error.kind, 'auth');
            const later = sendOf(raw);
            await clock.tickAsync(SEND_TIMEOUT_MS + 10);
            assert.strictEqual(later.error.kind, 'timeout');
        });
    });

    describe('close', () => {
        it('should give the kind of a failed close', async () => {
            const { raw, lib: producer } = create();
            producer.close = () => Promise.reject(new lib.NetworkError('Connection closed'));
            await assert.rejects(raw.close(), { kind: 'retriable' });
        });

        it('should give kind unknown to a close that throws at once, and not close again', async () => {
            const { raw, lib: producer } = create();
            let calls = 0;
            producer.close = () => {
                calls += 1;
                throw new Error('p4ss');
            };
            const failure = await raw.close().catch(err => err);
            assert.strictEqual(failure.kind, 'unknown');
            assert(!failure.message.includes('p4ss'));
            await raw.close().catch(() => {});
            assert.strictEqual(calls, 1);
        });

        it('should close the library producer once, with force', async () => {
            const { raw, lib: producer } = create();
            await Promise.all([raw.close(), raw.close()]);
            await raw.close();
            assert.deepStrictEqual(producer.closes, [true]);
        });

        it('should reject the sends in flight with kind closed and leave no timer', async () => {
            const { raw, lib: producer } = create();
            const outcomes = [1, 2, 3].map(() => watch(raw.send('key', Buffer.from('value'))));
            await raw.close();
            await clock.tickAsync(0);
            for (const outcome of outcomes) {
                assert.strictEqual(outcome.error.kind, 'closed');
            }
            assert.strictEqual(ownTimers().length, 0);
            producer.sends.forEach(entry => entry.resolve());
            await clock.tickAsync(SEND_TIMEOUT_MS + 10);
            const after = watch(raw.send('key', Buffer.from('value')));
            await clock.tickAsync(0);
            assert.strictEqual(after.error.kind, 'closed');
        });
    });

    describe('protocol log', () => {
        it('should turn the protocol log off when it loads, and say so once', () => {
            library = createFakeLibrary({ protocolLogOn: true });
            const client = createPlatformaticClient({ Producer: library.Producer, loggers: library.loggers });
            assert.strictEqual(library.loggers.protocol.enabled, false);
            assert.strictEqual(log.warn.callCount, 0);

            raws.push(client.create(recordOf(), { sendTimeoutMs: SEND_TIMEOUT_MS, log }));
            assert.strictEqual(log.warn.callCount, 1);
            raws.push(client.create(recordOf(), { sendTimeoutMs: SEND_TIMEOUT_MS, log }));
            assert.strictEqual(log.warn.callCount, 1);
            assert.strictEqual(library.made.length, 2);
        });

        it('should turn off the protocol log of the real library when it loads', () => {
            const protocolLog = lib.loggers.protocol;
            const before = protocolLog.enabled;
            protocolLog.enabled = true;
            try {
                createPlatformaticClient(lib);
                assert.strictEqual(protocolLog.enabled, false);
            } finally {
                protocolLog.enabled = before;
            }
        });

        it('should say nothing when the protocol log was off', () => {
            const { client } = create();
            raws.push(client.create(recordOf(), { sendTimeoutMs: SEND_TIMEOUT_MS, log }));
            assert.strictEqual(library.loggers.protocol.enabled, false);
            assert.strictEqual(log.warn.callCount, 0);
        });
    });

    describe('secrets', () => {
        it('should keep the secrets out of errors and logs', async () => {
            const secret = Object.assign(new Error('p4ss'), { code: 'p4ss' });
            const trees = [
                new lib.NetworkError('p4ss', { cause: secret }),
                new lib.MultipleErrors('p4ss', [new lib.AuthenticationError('p4ss', { cause: secret })]),
                new lib.TimeoutError('p4ss'),
                new lib.ProtocolError('MESSAGE_TOO_LARGE', 'p4ss'),
                new Error('p4ss'),
            ];
            const { raw, lib: producer } = create();
            const failures = [];
            for (const tree of trees) {
                const outcome = watch(raw.send('key', Buffer.from('value')));
                producer.sends[producer.sends.length - 1].reject(tree);
                await clock.tickAsync(0);
                failures.push(outcome.error);
            }
            producer.metadataResult = () => Promise.reject(trees[0]);
            failures.push(await raw.connect().catch(err => err));

            for (const err of failures) {
                assert(err instanceof Error);
                assert(!util.inspect(err, { depth: Infinity, showHidden: true }).includes('p4ss'));
                assert(!JSON.stringify(err, Object.getOwnPropertyNames(err)).includes('p4ss'));
                assert.strictEqual(err.cause, undefined);
            }
            for (const level of ['trace', 'debug', 'info', 'warn', 'error']) {
                assert(!util.inspect(log[level].args, { depth: Infinity }).includes('p4ss'));
            }
        });
    });
});
