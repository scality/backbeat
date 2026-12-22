const assert = require('assert');
const sinon = require('sinon');

const { useRecordCacheHarness, recordOf, V2, HOUR } = require('../../../utils/recordCacheHarness');

// Sinon fakes the timers while a test runs, so the tests keep the real one to
// let the runtime report an unhandled rejection
const realSetImmediate = setImmediate;

describe('deliveryWorker RecordCache edge cases', () => {
    const h = useRecordCacheHarness();
    const { setup, startCall, callAt, advanceTo, failure, destination, assertShareTimeout, fillSlots } = h;
    const record = (version, name = 'dest-a') => ({ found: true, record: recordOf(name, version) });

    it('should keep apart the same destination name in two accounts', async () => {
        const other = { accountId: '210987654321', name: 'dest-a' };
        setup(['manual'], id => ({ found: true, record: recordOf(id.name, V2, { Account: id.accountId }) }));

        const slow = await callAt(0);
        const quick = await callAt(0, other);

        assert.strictEqual(slow.done, false);
        assert.strictEqual(quick.done, true);
        assert.strictEqual(quick.value.record.Account, '210987654321');
        assert.strictEqual(h.fetcher.calls.length, 2);
    });

    it('should give a burst the new record', async () => {
        const updated = record(V2);
        setup([record(), 'manual']);

        await callAt(0);
        await advanceTo(60000);
        const burst = [startCall(), startCall(), startCall()];
        await h.clock.tickAsync(5);
        h.pending[0].resolve(updated);
        await h.clock.tickAsync(0);

        assert.strictEqual(h.fetcher.calls.length, 2);
        for (const call of burst) {
            assert.deepStrictEqual(call.value, updated);
        }
        assert.strictEqual(h.timers(), 0);
    });

    it('should give the stale record to the events that share a failed refresh', async () => {
        setup([record(), 'manual']);
        await callAt(0);

        const starter = await callAt(60000);
        const joined = await callAt(60500);
        h.pending[0].reject(failure('unavailable', 'ECONNREFUSED'));
        await h.clock.tickAsync(0);

        for (const call of [starter, joined]) {
            assert.deepStrictEqual(call.value.stale, { kind: 'unavailable', code: 'ECONNREFUSED', ageMs: 60500 });
        }
        sinon.assert.calledOnce(h.log.warn);
    });

    it('should reject a refused fetch with no record', async () => {
        setup([failure('denied', 'AccessDenied')]);

        const call = await callAt(0);

        assert.strictEqual(call.error.kind, 'denied');
        assert.strictEqual(call.error.code, 'AccessDenied');
        assert.strictEqual(h.cache.size(), 1);
    });

    it('should reject a not-found answer as refused 1 h after the last good fetch', async () => {
        setup([{ found: false }], () => failure('denied', 'AccessDenied'));
        await callAt(0);

        const served = await callAt(60000);
        const last = await callAt(HOUR - 1);
        const limit = await callAt(HOUR);

        assert.deepStrictEqual(served.value, { found: false });
        assert.deepStrictEqual(last.value, { found: false });
        assert.strictEqual(limit.error.kind, 'denied');
        assert.strictEqual(limit.error.code, 'AccessDenied');
    });

    it('should reject as denied 1 h after the last good fetch when no fetch is free', async () => {
        setup([record(), failure('denied', 'AccessDenied')], 'manual');
        await callAt(0);
        await callAt(60000);
        await advanceTo(HOUR);
        await fillSlots();

        const refused = await callAt(HOUR);

        assert.strictEqual(refused.error.kind, 'denied');
        assert.strictEqual(refused.error.code, 'AccessDenied');
    });

    it('should end a refusal at a good not-found answer', async () => {
        setup([record(), failure('denied', 'AccessDenied')], () => failure('unavailable', 'AttemptTimeout'));
        await callAt(0);
        const refused = await callAt(60000);
        const held = await callAt(2 * HOUR);
        h.fetcher.fallback = () => ({ found: false });
        const ended = await callAt(2 * HOUR + 60000);
        h.fetcher.fallback = () => failure('unavailable', 'AttemptTimeout');

        const outage = await callAt(5 * HOUR);

        assert.strictEqual(refused.value.stale.kind, 'denied');
        assert.strictEqual(held.error.kind, 'denied');
        assert.deepStrictEqual(ended.value, { found: false });
        assert.deepStrictEqual(outage.value, { found: false });
    });

    it('should free the slot of a fetch that throws at once', async () => {
        setup([], () => {
            throw new Error('thrown at once');
        });

        const failed = [];
        for (let i = 0; i < 20; i += 1) {
            failed.push(await callAt(0, destination(`d-${i}`)));
        }
        h.fetcher.fallback = id => ({ found: true, record: recordOf(id.name) });
        const ok = await callAt(0, destination('fine'));

        assert.ok(failed.every(call => call.done));
        assert.ok(failed.every(call => call.error.code === 'Error'));
        assert.deepStrictEqual(ok.value, { found: true, record: recordOf('fine') });
        assert.strictEqual(h.timers(), 0);
    });

    it('should settle a long queue of fetches that throw at once', async () => {
        // 16 fetches run and 3000 wait. Without the tick before each fetch, a fetch
        // that throws at once starts the next one inside the same call, and the
        // chain of 3000 calls overflows the stack.
        const running = 16;
        const queued = 3000;
        setup([], 'manual');
        const calls = [];
        for (let i = 0; i < running + queued; i += 1) {
            calls.push(startCall(destination(`d-${i}`)));
        }
        await h.clock.tickAsync(0);
        h.fetcher.fallback = () => {
            throw new Error('thrown at once');
        };

        h.pending.splice(0).forEach(one => one.resolve({ found: true, record: recordOf(one.id.name) }));
        await h.clock.tickAsync(0);

        assert.ok(calls.every(call => call.done));
        assert.strictEqual(calls.filter(call => call.error).length, queued);
        assert.strictEqual(h.timers(), 0);
    });

    it('should raise no unhandled rejection when a fetch fails after the other events left', async () => {
        const seen = [];
        const onRejection = reason => seen.push(reason);
        process.on('unhandledRejection', onRejection);
        try {
            setup(['manual']);
            await callAt(0);
            const dropped = await callAt(100);
            await advanceTo(2000);
            assertShareTimeout(dropped);
            h.pending[0].reject(failure('unavailable'));
            await h.clock.tickAsync(0);
            await new Promise(resolve => realSetImmediate(resolve));
        } finally {
            process.off('unhandledRejection', onRejection);
        }

        assert.deepStrictEqual(seen, []);
    });
});
