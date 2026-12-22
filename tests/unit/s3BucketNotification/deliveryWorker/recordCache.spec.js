const assert = require('assert');
const sinon = require('sinon');

const { RecordFetchError } = require('../../../../extensions/s3BucketNotification/deliveryWorker/recordClient');
const { useRecordCacheHarness, recordOf, V1, V2, HOUR } = require('../../../utils/recordCacheHarness');

describe('deliveryWorker RecordCache', () => {
    const h = useRecordCacheHarness();
    const {
        setup, startCall, callAt, advanceTo, fetchesOf, loggedText, failure, destination,
        fetchMany, fillSlots, releaseSlots, assertShareTimeout,
    } = h;
    const record = (version = V1) => ({ found: true, record: recordOf('dest-a', version) });

    it('should serve the record for 60 s, and log a change of a valid version', async () => {
        setup([record(V1), record(V1), record(V2)]);

        const calls = [];
        for (const at of [0, 59999, 60000, 119999, 120000]) {
            calls.push(await callAt(at));
        }

        assert.strictEqual(h.fetcher.calls.length, 3);
        assert.deepStrictEqual(calls[1].value, record(V1));
        sinon.assert.calledOnce(h.log.info);
        assert.deepStrictEqual(h.log.info.firstCall.args[1], {
            method: 'RecordCache.fetchRecord',
            accountId: '123456789012',
            name: 'dest-a',
            previousVersion: V1,
            version: V2,
        });
        assert.strictEqual(h.timers(), 0);
    });

    it('should neither compare nor log a version that is not 1 to 64 characters of 0-9TZ:.+-', async () => {
        const wrong = [{ a: 1 }, 'two words', '1'.repeat(65), 5];
        const asked = {};
        setup([], id => {
            asked[id.name] = (asked[id.name] || 0) + 1;
            const version = asked[id.name] === 1 ? V1 : wrong[Number(id.name.slice(4))];
            return { found: true, record: recordOf(id.name, version) };
        });

        for (const at of [0, 60000]) {
            for (let i = 0; i < wrong.length; i += 1) {
                await callAt(at, destination(`bad-${i}`));
            }
        }

        assert.strictEqual(h.fetcher.calls.length, 8);
        sinon.assert.notCalled(h.log.info);
        assert.ok(!loggedText().includes('two words'));
    });

    it('should keep a not-found answer for 60 s, and keep it when its refresh fails', async () => {
        const found = record();
        setup([{ found: false }, found, { found: false }, failure('unavailable')]);

        const values = [];
        for (const at of [0, 30000, 60000, 120000, 180000, 239999]) {
            values.push((await callAt(at)).value);
        }

        assert.strictEqual(h.fetcher.calls.length, 4);
        assert.deepStrictEqual(values, [{ found: false }, { found: false }, found, { found: false },
            { found: false }, { found: false }]);
        sinon.assert.calledOnce(h.log.warn);
    });

    it('should let the others wait 1 s for a hung refresh, and mark a record after a failed one', async () => {
        setup([record(), 'manual', 'manual']);
        await callAt(0);

        const starter = await callAt(60000);
        const joined = await callAt(60900);
        await advanceTo(61000);
        const late = await callAt(65000);
        await advanceTo(69000);
        h.pending[0].reject(failure('unavailable', 'AttemptTimeout'));
        await h.clock.tickAsync(0);
        const served = await callAt(128999);
        const retry = await callAt(129000);
        const waiting = await callAt(129500);
        await advanceTo(135000);
        h.pending[1].resolve(record(V2));
        await h.clock.tickAsync(0);

        for (const call of [joined, late]) {
            assert.deepStrictEqual(call.value, record());
        }
        assert.strictEqual(joined.at, 61000);
        assert.strictEqual(late.at, 65000);
        const stale = { kind: 'unavailable', code: 'AttemptTimeout' };
        assert.deepStrictEqual(starter.value.stale, { ...stale, ageMs: 69000 });
        assert.deepStrictEqual(served.value.stale, { ...stale, ageMs: 128999 });
        assert.deepStrictEqual(waiting.value.stale, { ...stale, ageMs: 130000 });
        assert.strictEqual(waiting.at, 130000);
        assert.deepStrictEqual(retry.value, record(V2));
        assert.strictEqual(h.fetcher.calls.length, 3);
        sinon.assert.calledOnce(h.log.warn);
        assert.deepStrictEqual(h.log.warn.firstCall.args, ['destination record not refreshed', {
            method: 'RecordCache.fetchRecord',
            accountId: '123456789012',
            name: 'dest-a',
            ...stale,
            ageMs: 69000,
        }]);
        assert.strictEqual(h.timers(), 0);
    });

    it('should make the other events of a destination with no record wait at most 2 s', async () => {
        const other = destination('dest-b');
        setup(['manual', 'manual']);

        const starter = await callAt(0);
        await callAt(0, other);
        const second = await callAt(100);
        const joinedOther = await callAt(500, other);
        const third = await callAt(1000);
        await advanceTo(1500);
        h.pending[1].resolve({ found: true, record: recordOf('dest-b') });
        await h.clock.tickAsync(0);
        // Only the two events of the slow destination still hold a timer
        assert.strictEqual(h.timers(), 2);
        await advanceTo(1999);
        assert.strictEqual(second.done || third.done, false);
        await advanceTo(2000);
        const late = await callAt(2001);
        await advanceTo(5000);
        h.pending[0].resolve(record());
        await h.clock.tickAsync(0);
        const next = await callAt(5001);

        assert.deepStrictEqual(joinedOther.value, { found: true, record: recordOf('dest-b') });
        for (const call of [second, third, late]) {
            assertShareTimeout(call);
        }
        assert.deepStrictEqual([second.at, third.at, late.at], [2000, 2000, 2001]);
        assert.deepStrictEqual(starter.value, record());
        assert.deepStrictEqual(next.value, record());
        assert.strictEqual(h.fetcher.calls.length, 2);
        assert.strictEqual(h.timers(), 0);
    });

    it('should count the 2 s from the request while the fetch waits for a place, then from its start', async () => {
        const t0 = 30000;
        setup([], 'manual');
        await advanceTo(t0);
        await fillSlots('h');

        const starter = await callAt(t0);
        const early = await callAt(t0 + 500);
        await advanceTo(t0 + 1000);
        h.pending[0].resolve({ found: true, record: recordOf('h-0') });
        await h.clock.tickAsync(0);
        const joined = await callAt(t0 + 1500);
        await advanceTo(t0 + 4000);

        assert.strictEqual(fetchesOf('dest-a'), 1);
        assert.strictEqual(starter.done, false);
        assertShareTimeout(early);
        assert.strictEqual(early.at, t0 + 2000);
        assertShareTimeout(joined);
        assert.strictEqual(joined.at, t0 + 3000);
    });

    it('should wait 10 s for a place, then pause 10 s, and pause 10 s after a failed fetch', async () => {
        setup([failure('unavailable', 'ECONNREFUSED')], 'hang');

        const failed = await callAt(0);
        const during = await callAt(9999);
        const retried = await callAt(10000);
        await fillSlots('h');
        const waiting = startCall(destination('late'));
        await advanceTo(19999);
        assert.strictEqual(waiting.done, false);
        await advanceTo(20000);
        const paused = [await callAt(20001, destination('late')), await callAt(29999, destination('late'))];
        await advanceTo(30000);
        const again = startCall(destination('late'));
        await advanceTo(39999);

        assert.strictEqual(during.error.code, failed.error.code);
        assert.strictEqual(during.at, during.from);
        assert.strictEqual(fetchesOf('dest-a'), 2);
        assert.strictEqual(retried.done, false);
        assert.strictEqual(waiting.error.code, 'FetchWaitTimeout');
        assert.strictEqual(waiting.error.attempts, 0);
        assert.strictEqual(waiting.at, 20000);
        for (const call of paused) {
            assert.strictEqual(call.error.code, 'FetchWaitTimeout');
            assert.strictEqual(call.at, call.from);
        }
        assert.strictEqual(again.done, false);
        assert.strictEqual(fetchesOf('late'), 0);
    });

    it('should stop serving a record 1 h after the last good fetch when a refusal was seen', async () => {
        let tries = 0;
        setup([record()], () => {
            tries += 1;
            return tries <= 30 ? failure('denied', 'AccessDenied') : failure('unavailable', 'AttemptTimeout');
        });

        await callAt(0);
        const refused = await callAt(60000);
        for (let minute = 2; minute < 60; minute += 1) {
            await callAt(minute * 60000);
        }
        const last = await callAt(HOUR - 1);
        const limit = await callAt(HOUR);
        const after = await callAt(HOUR + 1);
        h.fetcher.fallback = () => record(V2);
        const recovered = await callAt(HOUR + 60000);
        h.fetcher.fallback = () => failure('unavailable', 'AttemptTimeout');
        const outage = await callAt(4 * HOUR);

        assert.strictEqual(refused.value.stale.kind, 'denied');
        assert.strictEqual(last.value.stale.kind, 'unavailable');
        for (const call of [limit, after]) {
            assert.strictEqual(call.error.kind, 'denied');
            assert.strictEqual(call.error.code, 'AccessDenied');
        }
        assert.deepStrictEqual(recovered.value, record(V2));
        assert.strictEqual(outage.value.stale.kind, 'unavailable');
        assert.strictEqual(h.fetcher.calls.length, 63);
    });

    it('should serve at once when no fetch is free, and name the last failure', async () => {
        const answer = id => (id.name === 'dest-a' ? record(V2) : 'manual');
        setup([record(), failure('denied', 'AccessDenied')], answer);
        await callAt(0);
        await callAt(60000);

        await advanceTo(120000);
        await fillSlots();
        const warned = h.log.warn.callCount;
        const busy = await callAt(120000);
        await callAt(120001);
        await callAt(150000);
        const skipLogs = h.log.warn.args.slice(warned);
        await releaseSlots();
        const good = await callAt(180000);
        await advanceTo(240000);
        await fillSlots('again');
        const busyAgain = await callAt(240000);

        assert.deepStrictEqual(busy.value.stale, { kind: 'denied', code: 'FetchSlotsBusy', ageMs: 120000 });
        assert.strictEqual(skipLogs.length, 1);
        assert.strictEqual(skipLogs[0][1].code, 'FetchSlotsBusy');
        assert.deepStrictEqual(good.value, record(V2));
        assert.deepStrictEqual(busyAgain.value.stale,
            { kind: 'unavailable', code: 'FetchSlotsBusy', ageMs: 60000 });
        assert.strictEqual(fetchesOf('dest-a'), 3);
    });

    it('should give each event its own error when they share a failed fetch', async () => {
        const error = failure('unavailable', 'ECONNREFUSED');
        setup(['manual']);

        const calls = [await callAt(0), await callAt(100), await callAt(200)];
        h.pending[0].reject(error);
        await h.clock.tickAsync(0);
        const paused = [await callAt(300), await callAt(400)];

        const all = [...calls, ...paused].map(call => call.error);
        assert.strictEqual(new Set(all).size, 5);
        assert.ok(!all.includes(error));
        for (const caught of all) {
            assert.deepStrictEqual({ ...caught }, { ...error });
        }
        assert.strictEqual(h.fetcher.calls.length, 1);
    });

    it('should reject a malformed answer and cache no record', async () => {
        setup([{ found: true, record: null }, undefined]);

        const first = await callAt(0);
        const second = await callAt(10000);

        for (const call of [first, second]) {
            assert.ok(call.error instanceof RecordFetchError);
            assert.strictEqual(call.error.code, 'BadAnswer');
        }
        assert.strictEqual(h.fetcher.calls.length, 2);
    });

    it('should run 16 fetches at once, in arrival order', async () => {
        setup([], id => (id.name === 'fresh' ? { found: true, record: recordOf('fresh') } : 'manual'));
        await callAt(0, destination('fresh'));

        const calls = [];
        for (let i = 0; i < 20; i += 1) {
            calls.push(startCall(destination(`d-${i}`)));
        }
        await h.clock.tickAsync(0);
        const meanwhile = await callAt(0, destination('fresh'));
        assert.strictEqual(meanwhile.done, true);

        let settled = 0;
        while (h.pending.length > 0) {
            const one = h.pending.shift();
            if (settled % 3 === 0) {
                one.reject(failure('unavailable'));
            } else {
                one.resolve({ found: true, record: recordOf(one.id.name) });
            }
            settled += 1;
            await h.clock.tickAsync(0);
        }

        assert.strictEqual(settled, 20);
        assert.deepStrictEqual(h.fetcher.calls.slice(1).map(call => call.id.name),
            Array.from({ length: 20 }, (_, i) => `d-${i}`));
        assert.ok(calls.every(call => call.done));
        assert.strictEqual(h.fetcher.maxRunning, 16);
        assert.strictEqual(h.timers(), 0);
    });

    it('should remove the least recently used entry, and store the result of a removed one', async () => {
        setup([record(), record(), 'manual', 'manual']);
        const b = destination('dest-b');
        await callAt(0);
        await callAt(0, b);
        await advanceTo(60000);
        const refreshA = startCall();
        const refreshB = startCall(b);
        await h.clock.tickAsync(0);
        h.fetcher.fallback = id => ({ found: true, record: recordOf(id.name) });

        await fetchMany(10000);
        h.pending[0].resolve(record(V2));
        h.pending[1].reject(failure('unavailable', 'ECONNREFUSED'));
        await h.clock.tickAsync(0);
        const nextA = await callAt(60001);
        const nextB = await callAt(60001, b);

        assert.strictEqual(h.cache.size(), 10000);
        assert.deepStrictEqual(refreshA.value, record(V2));
        assert.strictEqual(refreshB.value.stale.code, 'ECONNREFUSED');
        assert.deepStrictEqual(nextA.value, record(V2));
        assert.strictEqual(nextB.value.stale.code, 'ECONNREFUSED');
        assert.strictEqual(fetchesOf('dest-a'), 2);
        await callAt(60001, destination('d-0'));
        assert.strictEqual(fetchesOf('d-0'), 2);
    });

    it('should keep an entry that was read in between', async () => {
        setup([]);

        await fetchMany(10000);
        await h.cache.fetchRecord(destination('d-0'));
        await h.cache.fetchRecord(destination('d-10000'));
        await h.cache.fetchRecord(destination('d-1'));

        assert.strictEqual(fetchesOf('d-0'), 1);
        assert.strictEqual(fetchesOf('d-1'), 2);
    });

    it('should keep the record out of logs and errors', async () => {
        const secret = { Name: 'dest-a', UpdatedAt: V1, Auth: { Sasl: { Password: 'p4ss' } } };
        const leaky = Object.assign(new Error('answer held p4ss'), { code: 'p4ss', body: 'p4ss' });
        setup([{ found: true, record: secret }, leaky, leaky]);

        await callAt(0);
        const refresh = await callAt(60000);
        const none = await callAt(60000, destination('other'));

        assert.ok(none.error instanceof RecordFetchError);
        assert.ok(!JSON.stringify({ message: none.error.message, ...none.error }).includes('p4ss'));
        assert.deepStrictEqual(refresh.value.stale, { kind: 'unavailable', code: 'Error', ageMs: 60000 });
        assert.ok(!loggedText().includes('p4ss'));
    });
});
