const assert = require('assert');

const POLL_MS = 100;

// Starts a promise and records how it ends, so that a test can let the
// time pass and then look at the outcome.
function watch(promise) {
    const outcome = { settled: false };
    promise.then(value => {
        outcome.settled = true;
        outcome.value = value;
    }, err => {
        outcome.settled = true;
        outcome.error = err;
    });
    return outcome;
}

/**
 * The behavior that every Kafka client of the notification producer owes,
 * checked through the producer that wraps it.
 *
 * @param {string} name - what is under test
 * @param {object} options
 * @param {object} options.scenarios - one async function for each case: ack,
 *   hang, refusedLoginAtConnect, refusedLoginDuringSend, connectRefused,
 *   tooLarge, topicMissing and forbidden. Each gives
 *   { producer, key, value, sendTimeoutMs } for a producer that is not
 *   connected, or { skip: '<reason>' }.
 * @param {function} options.waitMs - async function that lets the time pass:
 *   a clock tick on a fake, real time on a real Kafka
 * @returns {undefined}
 */
function describeProducerContract(name, { scenarios, waitMs }) {
    describe(`notification producer contract: ${name}`, () => {
        // Loaded when a test runs, so that a missing module fails its tests only.
        const backstopMs = () => require(
            '../../extensions/s3BucketNotification/deliveryWorker/producer').BACKSTOP_MARGIN_MS;

        let opened = [];

        async function closeAll() {
            const producers = opened;
            opened = [];
            for (const producer of producers) {
                try {
                    await producer.close();
                } catch {
                    // The next producer must still be closed.
                }
            }
        }

        async function open(scenario, context) {
            const result = await scenarios[scenario]();
            if (result.skip) {
                context.skip();
            }
            opened.push(result.producer);
            return result;
        }

        // Lets the time pass in steps until the outcome is there, or the
        // limit is reached.
        async function settle(outcome, limitMs) {
            for (let spent = 0; !outcome.settled && spent <= limitMs; spent += POLL_MS) {
                await waitMs(POLL_MS);
            }
        }

        function assertKind(outcome, kind) {
            assert.strictEqual(outcome.settled, true, 'the call must give a result');
            assert(outcome.error, 'the send must reject');
            assert.strictEqual(outcome.error.kind, kind);
        }

        beforeEach(closeAll);
        afterEach(closeAll);

        it('should resolve a send on the ack', async function test() {
            const { producer, key, value, sendTimeoutMs } = await open('ack', this);
            await producer.connect();
            const outcome = watch(producer.send(key, value));
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assert.strictEqual(outcome.settled, true);
            assert.strictEqual(outcome.error, undefined);
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should give kind timeout to a send that gets no answer', async function test() {
            const { producer, key, value, sendTimeoutMs } = await open('hang', this);
            await producer.connect();
            const outcome = watch(producer.send(key, value));
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'timeout');
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should give kind auth to a connect that the broker refuses', async function test() {
            const { producer, sendTimeoutMs } = await open('refusedLoginAtConnect', this);
            const outcome = watch(producer.connect());
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'auth');
        });

        it('should give kind auth to a send that fails on a refused login', async function test() {
            const { producer, key, value, sendTimeoutMs } = await open('refusedLoginDuringSend', this);
            await producer.connect();
            const outcome = watch(producer.send(key, value));
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'auth');
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should give kind connect to a connect that cannot reach the broker', async function test() {
            const { producer, sendTimeoutMs } = await open('connectRefused', this);
            const outcome = watch(producer.connect());
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'connect');
        });

        it('should give kind too_large to a message over the limit', async function test() {
            const { producer, key, value, sendTimeoutMs } = await open('tooLarge', this);
            await producer.connect();
            const outcome = watch(producer.send(key, value));
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'too_large');
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should give kind topic_missing to a send to a topic that does not exist', async function test() {
            const { producer, key, value, sendTimeoutMs } = await open('topicMissing', this);
            await producer.connect();
            const outcome = watch(producer.send(key, value));
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'topic_missing');
            assert.strictEqual(producer.inFlight(), 0);
        });

        it('should give kind authz to a send that the broker does not allow', async function test() {
            const { producer, key, value, sendTimeoutMs } = await open('forbidden', this);
            await producer.connect();
            const outcome = watch(producer.send(key, value));
            await settle(outcome, sendTimeoutMs + backstopMs() + POLL_MS);
            assertKind(outcome, 'authz');
            assert.strictEqual(producer.inFlight(), 0);
        });
    });
}

module.exports = { describeProducerContract, watch };
