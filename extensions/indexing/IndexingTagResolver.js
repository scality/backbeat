const LRUCache = require('@scality/arsenal').algorithms.cache.LRUCache;

const REFRESH_BACKOFF_MS = 1000;
const REFRESH_BACKOFF_MAX_MS = 60000;

/**
 * Tells whether a bucket is indexed, i.e. carries the configured tag.
 *
 * The state comes from two places:
 * - the bucket entries of the metadata log, in order, with the tags in the
 *   bucket attributes (`update`, `remove`): authoritative once seen;
 * - for a bucket not seen yet by this reader, one lookup of the bucket
 *   attributes in the metadata service (`lookup`), because a tag set before the
 *   reader started never appears in the log it reads.
 *
 * An answer is refreshed after `tagCacheTtlMs` (60 s by default) when a
 * `lookup` function exists: a tag changed on a raft session or a shard that
 * another populator reads is then noticed within that time. The refresh runs in
 * the background and the last known answer keeps being used meanwhile; when it
 * fails the last answer is kept, the failure counted and the next try delayed
 * (1 s, doubling, up to 60 s). Without a `lookup` the answer cannot be
 * refreshed and is kept as long as the bucket stays cached.
 *
 * Without a `lookup` function an unseen bucket counts as not indexed. A first
 * lookup that fails or takes too long counts as "not indexed" for that
 * question, is not cached, and is counted.
 */
class IndexingTagResolver {
    /**
     * @param {Object} params - constructor params
     * @param {string} params.tagKey - tag key
     * @param {string} params.tagValue - tag value
     * @param {number} params.maxCachedBuckets - buckets kept in memory
     * @param {number} [params.tagCacheTtlMs] - time an answer is kept, 0 for ever
     * @param {function} [params.lookup] - async (bucket) => tag array, or
     * null if the bucket does not exist
     * @param {number} [params.lookupTimeoutMs] - time given to a lookup
     * @param {function} [params.onLookupFailure] - called when a lookup failed
     * @param {function} [params.onRefreshFailure] - called when a refresh failed
     * @param {Logger} params.logger - logger
     */
    constructor(params) {
        this._tagKey = params.tagKey;
        this._tagValue = params.tagValue;
        this._lookup = params.lookup;
        this._lookupTimeoutMs = params.lookupTimeoutMs || 5000;
        this._log = params.logger;
        this._onLookupFailure = params.onLookupFailure;
        this._onRefreshFailure = params.onRefreshFailure;
        this._cache = new LRUCache(params.maxCachedBuckets);
        this._ttlMs = params.tagCacheTtlMs === undefined ? 60000 : params.tagCacheTtlMs;
        this._pendingLookups = new Map();
        this._inflight = new Map();
        this.lookupFailures = 0;
        this.refreshFailures = 0;
    }

    /**
     * @return {boolean} true if an unseen bucket can be looked up
     */
    canLookup() {
        return typeof this._lookup === 'function';
    }

    /**
     * @param {Object[]|undefined} tags - bucket tags, [{ Key, Value }]
     * @return {boolean} true if the tags hold the configured tag
     */
    hasIndexingTag(tags) {
        return Array.isArray(tags) && tags.some(tag => tag && tag.Key === this._tagKey && tag.Value === this._tagValue);
    }

    /**
     * Record the tags of a bucket read from a bucket entry of the log.
     * @param {string} bucket - bucket name
     * @param {Object[]|undefined} tags - bucket tags
     * @return {boolean} true if the bucket is indexed
     */
    update(bucket, tags) {
        for (const lookup of this._pendingLookups.get(bucket) ?? []) {
            lookup.changed = true;
        }
        const tagged = this.hasIndexingTag(tags);
        this._set(bucket, tagged);
        return tagged;
    }

    _set(bucket, tagged) {
        this._cache.add(bucket, { tagged, at: Date.now() });
    }

    // true when the answer is old and nothing keeps us from reading it again
    _dueForRefresh(entry) {
        const now = Date.now();
        return this._ttlMs > 0 && this.canLookup() && now - entry.at >= this._ttlMs && now >= (entry.nextTry || 0);
    }

    /**
     * Forget a bucket (deleted).
     * @param {string} bucket - bucket name
     * @return {undefined}
     */
    remove(bucket) {
        for (const lookup of this._pendingLookups.get(bucket) ?? []) {
            lookup.changed = true;
        }
        this._cache.remove(bucket);
    }

    /**
     * The last known state, even an old one: when it is due the read that
     * refreshes it starts in the background.
     * @param {string} bucket - bucket name
     * @return {boolean|undefined} the known state, undefined if not known
     */
    getCached(bucket) {
        const entry = this._cache.get(bucket);
        if (!entry) {
            return undefined;
        }
        if (this._dueForRefresh(entry)) {
            this._lookupShared(bucket);
        }
        return entry.tagged;
    }

    /**
     * Never rejects.
     * @param {string} bucket - bucket name
     * @return {Promise<boolean>} true if the bucket is indexed
     */
    async isTagged(bucket) {
        return (await this.resolve(bucket)).tagged;
    }

    /**
     * Never rejects.
     * @param {string} bucket - bucket name
     * @return {Promise<{tagged: boolean, failed: boolean}>} the state, and
     * whether it is a "not indexed" only because the read failed
     */
    async resolve(bucket) {
        const cached = this.getCached(bucket);
        if (cached !== undefined) {
            return { tagged: cached, failed: false };
        }
        if (!this.canLookup()) {
            return { tagged: false, failed: false };
        }
        return this._lookupShared(bucket);
    }

    // one lookup at a time for a bucket
    _lookupShared(bucket) {
        let inflight = this._inflight.get(bucket);
        if (!inflight) {
            inflight = this._lookupOnce(bucket).finally(() => this._inflight.delete(bucket));
            this._inflight.set(bucket, inflight);
        }
        return inflight;
    }

    async _lookupOnce(bucket) {
        const lookup = { changed: false };
        const lookups = this._pendingLookups.get(bucket) ?? new Set();
        lookups.add(lookup);
        this._pendingLookups.set(bucket, lookups);
        let timer;
        try {
            const timeout = new Promise((resolve, reject) => {
                timer = setTimeout(() => reject(new Error('lookup timed out')), this._lookupTimeoutMs);
            });
            const tags = await Promise.race([this._lookup(bucket), timeout]);
            if (tags === null) {
                this._cache.remove(bucket);
                return { tagged: false, failed: false };
            }
            const tagged = this.hasIndexingTag(tags);
            if (lookup.changed) {
                // a log entry for this bucket arrived while we were reading:
                // it is newer than what we read, so it wins (no entry left
                // means the bucket was deleted)
                return { tagged: this._cache.get(bucket)?.tagged === true, failed: false };
            }
            this._set(bucket, tagged);
            return { tagged, failed: false };
        } catch (err) {
            const known = this._cache.get(bucket);
            if (known) {
                // a refresh: keep the last answer (a hint published on an old
                // yes is harmless, a lost event is not) and ask again later
                known.failures = (known.failures || 0) + 1;
                const wait = REFRESH_BACKOFF_MS * 2 ** (known.failures - 1);
                known.nextTry = Date.now() + Math.min(wait, REFRESH_BACKOFF_MAX_MS);
                this.refreshFailures += 1;
                if (this._onRefreshFailure) {
                    this._onRefreshFailure();
                }
                this._log.warn('could not refresh the tags of a bucket, keeping the last answer', {
                    method: 'IndexingTagResolver._lookupOnce',
                    bucket,
                    failures: known.failures,
                    error: err.message,
                });
                return { tagged: known.tagged, failed: false };
            }
            this.lookupFailures += 1;
            if (this._onLookupFailure) {
                this._onLookupFailure();
            }
            this._log.warn('could not read the tags of a bucket, treating it as not indexed', {
                method: 'IndexingTagResolver._lookupOnce',
                bucket,
                error: err.message,
            });
            return { tagged: false, failed: true };
        } finally {
            clearTimeout(timer);
            lookups.delete(lookup);
            if (lookups.size === 0) {
                this._pendingLookups.delete(bucket);
            }
        }
    }
}

module.exports = IndexingTagResolver;
