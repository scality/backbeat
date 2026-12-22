const assert = require('assert');
const sinon = require('sinon');

const { RecordCache } = require('../../extensions/s3BucketNotification/deliveryWorker/recordCache');
const { RecordFetchError } = require('../../extensions/s3BucketNotification/deliveryWorker/recordClient');

const CACHE_FILE = 'deliveryWorker/recordCache.js';
const HOUR = 60 * 60 * 1000;
const V1 = '2026-12-01T10:00:00Z';
const V2 = '2026-12-02T10:00:00Z';
const dest = { accountId: '123456789012', name: 'dest-a' };

function recordOf(name, version = V1, extra = {}) {
    return { Name: name, UpdatedAt: version, ...extra };
}

function createLog() {
    return {
        trace: sinon.stub(),
        debug: sinon.stub(),
        info: sinon.stub(),
        warn: sinon.stub(),
        error: sinon.stub(),
    };
}

function failure(kind, code = 'Boom') {
    return new RecordFetchError({ kind, httpCode: null, code, attempts: 3 });
}

function destination(name) {
    return { accountId: dest.accountId, name };
}

/**
 * Sets up the fake clock, the logger and the scripted fetch of a RecordCache
 * test, and removes them after each test. Call it inside a `describe`.
 *
 * @return {Object} the helpers, and `clock`, `log`, `fetcher`, `cache` and
 * `pending` of the running test
 */
function useRecordCacheHarness() {
    let clock;
    let log;
    let fetcher;
    let cache;
    let pending;

    // The fake clock is global, so a timer of another test file can land on it
    // in a full run. Only the timers that the cache made count.
    const cacheTimers = new Set();
    let fakeTimers = null;

    // The fake clock puts the real functions back only on a global that it
    // still holds as its own, so the wrappers must go before it is removed.
    // Else the global is deleted, and the next test file has no timers.
    function unwrapTimers() {
        if (fakeTimers) {
            global.setTimeout = fakeTimers.set;
            global.clearTimeout = fakeTimers.clear;
            fakeTimers = null;
        }
    }

    function trackCacheTimers() {
        const fakeSet = global.setTimeout;
        const fakeClear = global.clearTimeout;
        fakeTimers = { set: fakeSet, clear: fakeClear };
        cacheTimers.clear();
        global.setTimeout = (fn, ms, ...args) => {
            if (!new Error().stack.includes(CACHE_FILE)) {
                return fakeSet(fn, ms, ...args);
            }
            const id = fakeSet((...rest) => {
                cacheTimers.delete(id);
                return fn(...rest);
            }, ms, ...args);
            cacheTimers.add(id);
            return id;
        };
        global.clearTimeout = id => {
            cacheTimers.delete(id);
            return fakeClear(id);
        };
    }

    beforeEach(() => {
        unwrapTimers();
        sinon.restore();
        clock = sinon.useFakeTimers();
        trackCacheTimers();
        log = createLog();
        pending = [];
    });

    afterEach(() => {
        unwrapTimers();
        sinon.restore();
    });

    // A scripted `fetchRecord`. A step is an answer, an error (rejects), 'hang'
    // (never settles), 'manual' (settles when the test calls `pending[n]`), or
    // a function of the destination that gives one of these. With no step
    // left, `fetchRecord.fallback` gives the step.
    function createFetcher(script = [], fallback = id => ({ found: true, record: recordOf(id.name) })) {
        const steps = [...script];
        const calls = [];
        let running = 0;
        const fetchRecord = id => {
            calls.push({ id, at: Date.now() });
            let step = steps.length > 0 ? steps.shift() : fetchRecord.fallback;
            while (typeof step === 'function') {
                step = step(id);
            }
            if (step === 'hang') {
                return new Promise(() => {});
            }
            if (step === 'manual') {
                running += 1;
                fetchRecord.maxRunning = Math.max(fetchRecord.maxRunning, running);
                return new Promise((resolve, reject) => {
                    pending.push({
                        id,
                        resolve: value => {
                            running -= 1;
                            resolve(value);
                        },
                        reject: err => {
                            running -= 1;
                            reject(err);
                        },
                    });
                });
            }
            if (step instanceof Error) {
                return Promise.reject(step);
            }
            return Promise.resolve(step);
        };
        fetchRecord.calls = calls;
        fetchRecord.fallback = fallback;
        fetchRecord.maxRunning = 0;
        return fetchRecord;
    }

    function setup(script, fallback) {
        fetcher = createFetcher(script, fallback);
        cache = new RecordCache({ fetchRecord: fetcher, log });
    }

    // An event for a destination: tracks how it settles
    function startCall(id = dest) {
        const call = { done: false, from: Date.now() };
        call.promise = cache.fetchRecord(id).then(
            value => Object.assign(call, { done: true, value, at: Date.now() }),
            error => Object.assign(call, { done: true, error, at: Date.now() }),
        );
        return call;
    }

    async function advanceTo(ms) {
        await clock.tickAsync(ms - Date.now());
    }

    // An event at a given time, with the microtasks that follow it flushed
    async function callAt(ms, id = dest) {
        await advanceTo(ms);
        const call = startCall(id);
        await clock.tickAsync(0);
        return call;
    }

    function fetchesOf(name) {
        return fetcher.calls.filter(call => call.id.name === name).length;
    }

    function loggedText() {
        return JSON.stringify(['trace', 'debug', 'info', 'warn', 'error'].map(level => log[level].args));
    }

    async function fetchMany(count) {
        for (let i = 0; i < count; i += 1) {
            await cache.fetchRecord(destination(`d-${i}`));
        }
    }

    // The cache runs 16 fetches at once. This starts that many, which wait for
    // the test to settle them, so that the next fetch has to wait for a place.
    // If another fetch already holds a place, one of these 16 waits.
    async function fillSlots(prefix = 'other') {
        for (let i = 0; i < 16; i += 1) {
            startCall(destination(`${prefix}-${i}`));
        }
        await clock.tickAsync(0);
    }

    async function releaseSlots() {
        pending.splice(0).forEach(one => one.resolve({ found: true, record: recordOf(one.id.name) }));
        await clock.tickAsync(0);
    }

    function assertShareTimeout(call) {
        assert.ok(call.error instanceof RecordFetchError);
        assert.strictEqual(call.error.kind, 'unavailable');
        assert.strictEqual(call.error.code, 'FetchShareTimeout');
        assert.strictEqual(call.error.attempts, 0);
    }

    return {
        get clock() { return clock; },
        get log() { return log; },
        get fetcher() { return fetcher; },
        get cache() { return cache; },
        get pending() { return pending; },
        setup,
        startCall,
        advanceTo,
        callAt,
        fetchesOf,
        loggedText,
        failure,
        destination,
        fillSlots,
        releaseSlots,
        timers: () => cacheTimers.size,
        fetchMany,
        assertShareTimeout,
    };
}

module.exports = {
    useRecordCacheHarness,
    recordOf,
    HOUR,
    V1,
    V2,
};
