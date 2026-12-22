const LRUCache = require('@scality/arsenal').algorithms.cache.LRUCache;

const { RecordFetchError } = require('./recordClient');

const FRESH_MS = 60 * 1000;
const MAX_ENTRIES = 10000;
const MAX_FETCHES = 16;
// How long a fetch for a destination with no record waits for a free place.
// The event that starts it then waits for the fetch itself.
const FETCH_WAIT_MS = 10 * 1000;
// After a failed fetch with no record, each event gets the same error for this
// long. Without it, the events of one destination that CloudServer cannot
// answer would each wait for a fetch, and hold the event slots of the worker
// for the whole outage.
const NO_RECORD_PAUSE_MS = 10 * 1000;
// Only the event that starts a refresh waits for it. The other events of the
// destination wait for at most this long, so that a hung refresh holds few of
// the worker's event slots.
const REFRESH_SHARE_MS = 1000;
// The event that starts a fetch for a destination with no record waits for all
// of it. The other events of that destination wait for this long, counted from
// the start of the fetch, then drop. Each of them holds an event slot of the
// worker while it waits, so a hung fetch would otherwise stop the other
// destinations for as long as the fetch lasts.
const NO_RECORD_SHARE_MS = 2000;
// A refusal can mean that the destination is gone or that the key is wrong.
// The cached record is kept for this long after the last good fetch.
const DENIED_STALE_MAX_MS = 60 * 60 * 1000;

const KIND_UNAVAILABLE = 'unavailable';
const KIND_DENIED = 'denied';
const CODE_SLOTS_BUSY = 'FetchSlotsBusy';
const CODE_WAIT_TIMEOUT = 'FetchWaitTimeout';
const CODE_SHARE_TIMEOUT = 'FetchShareTimeout';
const CODE_FALLBACK = 'Error';

// The version of a record is the `UpdatedAt` that CloudServer writes. Any other
// value is untrusted text, so it is neither compared nor logged.
const VERSION_PATTERN = /^[0-9TZ:.+-]{1,64}$/;

const TIMED_OUT = Symbol('timed out');

function versionOf(record) {
    const raw = record?.UpdatedAt;
    return typeof raw === 'string' && VERSION_PATTERN.test(raw) ? raw : null;
}

// Each event gets its own error, because a caller can add fields to the error
// that it sees, and the other events must not see them.
function copyOf(err) {
    return new RecordFetchError({
        kind: err.kind, httpCode: err.httpCode, code: err.code, attempts: err.attempts,
    });
}

// An error that is not a RecordFetchError can carry the text of the record in
// its message, so only the class and the code of a known error go further.
function asFetchError(err) {
    if (err instanceof RecordFetchError) {
        return err;
    }
    return new RecordFetchError({
        kind: KIND_UNAVAILABLE, httpCode: null, code: CODE_FALLBACK, attempts: 0,
    });
}

/**
 * Keeps the record of each tenant destination for a short time, so that one
 * fetch serves the events of a destination, and so that a CloudServer outage
 * does not stop delivery.
 *
 * An entry is a good answer (a record, or its absence), or the pause after a
 * failed fetch with no record. A fetch in flight is kept apart from the
 * entries, so that the removal of an entry does not stop it.
 */
class RecordCache {
    /**
     * @param {Object} params - dependencies
     * @param {function(Object): Promise<Object>} params.fetchRecord - as `RecordClient.fetchRecord`
     * @param {Object} params.log - werelogs logger
     */
    constructor({ fetchRecord, log }) {
        this._fetchRecord = fetchRecord;
        this._log = log;
        this._entries = new LRUCache(MAX_ENTRIES);
        this._inflight = new Map();
        this._queue = [];
        this._active = 0;
    }

    /**
     * @return {number} number of entries held
     */
    size() {
        return this._entries.count();
    }

    /**
     * @param {{ accountId: string, name: string }} id - destination, as parsed from its ARN
     * @return {Promise<{ found: true, record: Object, stale: (Object|undefined) } | { found: false }>}
     * the record, or its absence. `stale` tells that the last refresh failed.
     * Every event of a destination gets the same record object: the caller must not change it.
     * @throws {RecordFetchError} when there is no record to serve and no answer could be had
     */
    async fetchRecord({ accountId, name }) {
        const id = { accountId, name };
        const key = `${accountId}/${name}`;
        const now = performance.now();
        const job = this._inflight.get(key);
        if (job) {
            return await this._join(job, now);
        }
        const entry = this._entries.get(key);
        if (!entry || (entry.pause && now >= entry.pause.until)) {
            return await this._share(this._submit({ key, id, prev: null }).promise);
        }
        if (entry.pause) {
            throw copyOf(entry.pause.error);
        }
        if (now < entry.nextTryAt) {
            return this._serve(entry, now, entry.skip);
        }
        if (this._active >= MAX_FETCHES) {
            // The refresh does not run, and counts as a failed one: the next try
            // comes 60 s later, so that a worker with all its fetches busy does
            // not try again at each event.
            this._skipRefresh(entry, id, now, {
                kind: entry.lastFailure?.kind ?? KIND_UNAVAILABLE,
                code: CODE_SLOTS_BUSY,
            }, key);
            return this._serve(entry, now, entry.skip);
        }
        return await this._share(this._submit({ key, id, prev: entry }).promise);
    }

    _share(promise) {
        return promise.catch(err => {
            throw copyOf(err);
        });
    }

    // Joins a fetch in flight. Behind a cached answer, only the event that
    // started the refresh waits for it, and the others wait for a short time.
    async _join(job, now) {
        // The wait counts from the start of the fetch. While the fetch waits for
        // a free place it counts from the request, so an event that comes after
        // the fetch started has a new 2 s even if the first events had none left.
        const from = job.startedAt ?? job.createdAt;
        const remaining = from + (job.prev ? REFRESH_SHARE_MS : NO_RECORD_SHARE_MS) - now;
        if (remaining > 0) {
            const answer = await this._waitUpTo(job.promise, remaining);
            if (answer !== TIMED_OUT) {
                return answer;
            }
        }
        if (!job.prev) {
            throw new RecordFetchError({
                kind: KIND_UNAVAILABLE, httpCode: null, code: CODE_SHARE_TIMEOUT, attempts: 0,
            });
        }
        return this._serve(job.prev, performance.now(), job.prev.skip);
    }

    _waitUpTo(promise, ms) {
        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => resolve(TIMED_OUT), ms);
            promise.then(
                value => {
                    clearTimeout(timer);
                    resolve(value);
                },
                err => {
                    clearTimeout(timer);
                    reject(copyOf(err));
                },
            );
        });
    }

    // Starts the fetch when a slot is free, else queues it. Only a destination
    // with no record queues: one with a record is served from the cache.
    _submit({ key, id, prev }) {
        const job = { key, id, prev, createdAt: performance.now(), startedAt: null, timer: null };
        job.promise = new Promise((resolve, reject) => {
            job.settle = outcome => (outcome.error ? reject(outcome.error) : resolve(outcome.value));
        });
        this._inflight.set(key, job);
        if (this._active < MAX_FETCHES) {
            this._start(job);
        } else {
            this._queue.push(job);
            job.timer = setTimeout(() => this._giveUp(job), FETCH_WAIT_MS);
        }
        return job;
    }

    _start(job) {
        clearTimeout(job.timer);
        /* eslint-disable no-param-reassign */
        job.timer = null;
        job.startedAt = performance.now();
        /* eslint-enable no-param-reassign */
        this._active += 1;
        this._run(job);
    }

    _pump() {
        while (this._active < MAX_FETCHES && this._queue.length > 0) {
            this._start(this._queue.shift());
        }
    }

    // The wait for a free fetch ended: the fetch never runs
    _giveUp(job) {
        this._queue.splice(this._queue.indexOf(job), 1);
        this._inflight.delete(job.key);
        const error = new RecordFetchError({
            kind: KIND_UNAVAILABLE, httpCode: null, code: CODE_WAIT_TIMEOUT, attempts: 0,
        });
        this._pause(job.key, error, performance.now());
        job.settle({ error });
    }

    // Runs the fetch, then frees its slot and settles its waiters. It never
    // throws, and the slot is freed also when the fetch throws at once.
    async _run(job) {
        // Start the fetch on the next tick, so that a fetch that throws at once
        // does not end, and pump the queue again, inside the loop of `_pump`.
        await null;
        let outcome;
        try {
            const answer = await this._fetchRecord(job.id);
            outcome = { value: this._store(job, answer) };
        } catch (err) {
            try {
                outcome = this._failed(job, err);
            } catch {
                outcome = { error: asFetchError(null) };
            }
        } finally {
            this._inflight.delete(job.key);
            this._active -= 1;
            job.settle(outcome);
            this._pump();
        }
    }

    _store(job, answer) {
        const now = performance.now();
        let entry;
        if (answer?.found === true && answer.record !== null && typeof answer.record === 'object') {
            entry = { found: true, record: answer.record, version: versionOf(answer.record) };
        } else if (answer?.found === false) {
            entry = { found: false, record: null, version: null };
        } else {
            throw new RecordFetchError({
                kind: KIND_UNAVAILABLE, httpCode: null, code: 'BadAnswer', attempts: 0,
            });
        }
        Object.assign(entry, {
            lastGoodAt: now, nextTryAt: now + FRESH_MS, lastFailure: null, refusedCode: null, skip: null, pause: null,
        });
        const before = job.prev?.version;
        if (entry.version && before && entry.version !== before) {
            this._log.info('destination record version changed', {
                method: 'RecordCache.fetchRecord',
                accountId: job.id.accountId,
                name: job.id.name,
                previousVersion: before,
                version: entry.version,
            });
        }
        this._entries.add(job.key, entry);
        return entry.found ? { found: true, record: entry.record } : { found: false };
    }

    _failed(job, err) {
        const error = asFetchError(err);
        const now = performance.now();
        if (!job.prev) {
            this._pause(job.key, error, now);
            return { error };
        }
        const { prev } = job;
        prev.lastFailure = { kind: error.kind, code: error.code };
        if (error.kind === KIND_DENIED) {
            prev.refusedCode = error.code;
        }
        this._skipRefresh(prev, job.id, now, prev.lastFailure, job.key);
        try {
            return { value: this._serve(prev, now, prev.skip) };
        } catch (refused) {
            return { error: refused };
        }
    }

    // A refresh did not run, or failed: the cached answer stays, and the next
    // try is one period later.
    _skipRefresh(entry, id, now, marker, key) {
        /* eslint-disable no-param-reassign */
        entry.nextTryAt = now + FRESH_MS;
        entry.skip = { kind: marker.kind, code: marker.code };
        /* eslint-enable no-param-reassign */
        this._entries.add(key, entry);
        this._log.warn('destination record not refreshed', {
            method: 'RecordCache.fetchRecord',
            accountId: id.accountId,
            name: id.name,
            kind: marker.kind,
            code: marker.code,
            ageMs: Math.round(now - entry.lastGoodAt),
        });
    }

    _pause(key, error, now) {
        this._entries.add(key, { pause: { error, until: now + NO_RECORD_PAUSE_MS } });
    }

    // Gives the cached answer. A refusal holds until the next good fetch, also
    // through a later outage, because a timeout does not tell that the key
    // works again. From the maximum age on, the cached record is not served.
    // A cached "not found" follows the same rule: after that age it is as
    // doubtful as a record, so the event drops as refused, not as missing.
    _serve(entry, now, stale) {
        if (entry.refusedCode && now - entry.lastGoodAt >= DENIED_STALE_MAX_MS) {
            throw new RecordFetchError({
                kind: KIND_DENIED, httpCode: null, code: entry.refusedCode, attempts: 0,
            });
        }
        if (!entry.found) {
            return { found: false };
        }
        if (!stale) {
            return { found: true, record: entry.record };
        }
        return {
            found: true,
            record: entry.record,
            stale: { kind: stale.kind, code: stale.code, ageMs: Math.round(now - entry.lastGoodAt) },
        };
    }
}

module.exports = { RecordCache };
