const { mpuBucketPrefix } = require('@scality/arsenal').constants;
const { versioning } = require('@scality/arsenal');
const { ZenkoMetrics } = require('@scality/arsenal').metrics;
const { traceHeadersFromEntry } = require('@scality/arsenal/build/lib/tracing').kafka;
const BucketClient = require('@scality/bucketclient').RESTClient;

const QueuePopulatorExtension = require('../../lib/queuePopulator/QueuePopulatorExtension');
const safeJsonParse = require('../../lib/util/safeJsonParse');
const {
    extractBaseKey,
    extractVersionId,
    getEncodedVersionId,
    isShadowedMaster,
} = require('../../lib/util/versioning');
const constants = require('./constants');
const IndexingProducer = require('./IndexingProducer');
const IndexingTagResolver = require('./IndexingTagResolver');

const { hints } = constants;
const { encode: encodeVersionId } = versioning.VersionID;

const WARN_INTERVAL_MS = 60000;
const SEND_TIMEOUT_GRACE_MS = 200;

const messagesTotal = ZenkoMetrics.createCounter({
    name: 's3_indexing_messages_total',
    help: 'Messages of the indexing extension, by outcome: sent, dropped',
    labelNames: ['status'],
});

const droppedTotal = ZenkoMetrics.createCounter({
    name: 's3_indexing_messages_dropped_total',
    help: 'Messages of the indexing extension dropped, by reason',
    labelNames: ['reason'],
});

const refreshFailuresTotal = ZenkoMetrics.createCounter({
    name: 's3_indexing_tag_refresh_failures_total',
    help: 'Refreshes of the known tags of a bucket that failed; the last answer was kept',
});

const lookupFailuresTotal = ZenkoMetrics.createCounter({
    name: 's3_indexing_bucket_lookup_failures_total',
    help: 'Reads of the tags of a bucket that failed or timed out',
});

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/**
 * Turns the log entries of the buckets tagged for indexing into small JSON
 * envelopes (version 1) on the topic of the indexing stack. An envelope is a
 * hint that a key changed: it carries no authority, the consumer asks S3.
 *
 * The extension never fails or delays the shared batch of the populator:
 * `filterAsync` only does cheap synchronous work and queues the message in a
 * bounded memory queue; a background sender ships it. Delivery is best effort:
 * on overflow or after the retries the messages are dropped and counted.
 */
class IndexingQueuePopulator extends QueuePopulatorExtension {
    /**
     * @constructor
     * @param {Object} params - constructor params
     * @param {Object} params.config - indexing configuration
     * @param {Logger} params.logger - logger object
     * @param {Object} [params.bucketdConfig] - bucketd host, port and transport,
     * when the log source is bucketd: used to read the tags of a bucket not
     * seen in the log yet
     * @param {Object} [params.httpsConfig] - key, cert and ca for bucketd
     */
    constructor(params) {
        super(params);
        this.indexingConfig = params.config;
        this._producer = null;
        this._tagResolver = new IndexingTagResolver({
            tagKey: this.indexingConfig.tag.key,
            tagValue: this.indexingConfig.tag.value,
            maxCachedBuckets: this.indexingConfig.maxCachedBuckets,
            tagCacheTtlMs: this.indexingConfig.tagCacheTtlMs,
            lookupTimeoutMs: this.indexingConfig.lookupTimeoutMs,
            lookup: params.bucketdConfig ? this._bucketdLookup(params.bucketdConfig, params.httpsConfig) : undefined,
            onLookupFailure: () => lookupFailuresTotal.inc(),
            onRefreshFailure: () => refreshFailuresTotal.inc(),
            logger: this.log,
        });
        // messages of tagged buckets waiting to be sent, in log order
        this._queue = [];
        // events of buckets whose tags are being read, apart from the send
        // queue so that they cannot delay or push out a tagged bucket:
        // bucket => { items: [message], promise }
        this._held = new Map();
        this._heldCount = 0;
        this._draining = null;
        this._stopped = false;
        this._inflightCount = 0;
        this._stats = { sent: 0, dropped: 0, droppedByReason: {} };
        this._lastWarn = { time: 0, dropped: 0 };
    }

    /**
     * @param {Object} bucketdConfig - bucketd host, port and transport
     * @param {Object} [httpsConfig] - key, cert and ca
     * @return {function} async (bucket) => tags, null if no such bucket
     */
    _bucketdLookup(bucketdConfig, httpsConfig) {
        const { host, port } = bucketdConfig;
        const https = httpsConfig || {};
        const client =
            bucketdConfig.transport === 'https'
                ? new BucketClient(`${host}:${port}`, undefined, true, https.key, https.cert, https.ca)
                : new BucketClient(`${host}:${port}`);
        return bucket =>
            new Promise((resolve, reject) => {
                client.getBucketAttributes(bucket, `indexing-${Date.now()}`, (err, body) => {
                    if (err) {
                        if (err.is?.NoSuchBucket || err.code === 404) {
                            return resolve(null);
                        }
                        return reject(err);
                    }
                    const { error, result } = safeJsonParse(body);
                    if (error) {
                        return reject(error);
                    }
                    return resolve(result.tags || []);
                });
            });
    }

    /**
     * Create the producer of the indexing cluster. Called by QueuePopulator.
     * It does not wait for the cluster: the populator starts whether the
     * indexing Kafka is up or not, and messages wait in the queue.
     * @param {function} cb - callback
     * @return {undefined}
     */
    setupProducers(cb) {
        const { kafka, topic, pollIntervalMs, maxQueued, sendBatchSize, sendTimeoutMs } = this.indexingConfig;
        try {
            this._producer = new IndexingProducer({
                kafka: { hosts: kafka.hosts },
                topic,
                pollIntervalMs,
                // librdkafka's own queue holds the batch being sent next to a full queue of ours, no more
                maxQueuedMessages: maxQueued + sendBatchSize,
                messageTimeoutMs: sendTimeoutMs,
                compressionType: kafka.compressionType,
                requiredAcks: kafka.requiredAcks,
                producerParams: kafka.producerParams,
            });
        } catch (err) {
            return cb(err);
        }
        this._producer.on('error', err => {
            this.log.error('error from indexing producer', { topic, error: err.message });
        });
        return cb();
    }

    /**
     * Status of the extension, for the status output of the populator. It is
     * information only: the populator is healthy when only indexing is down.
     * @return {Object} status
     */
    getStatus() {
        return {
            producerReady: this._producer?.isReady?.() === true,
            queued: this._queue.length,
            held: this._heldCount,
            sent: this._stats.sent,
            dropped: this._stats.dropped,
            droppedByReason: { ...this._stats.droppedByReason },
            bucketLookupFailures: this._tagResolver.lookupFailures,
            tagRefreshFailures: this._tagResolver.refreshFailures,
        };
    }

    /**
     * Give the queue a deadline to empty, then close the producer.
     * @param {function} cb - callback
     * @return {undefined}
     */
    close(cb) {
        const { closeTimeoutMs } = this.indexingConfig;
        let timer;
        const deadline = new Promise(resolve => {
            timer = setTimeout(resolve, closeTimeoutMs);
        });
        const flushed = (async () => {
            while (this._queue.length > 0 || this._draining || this._held.size > 0) {
                this._scheduleDrain();
                await Promise.all([this._draining, ...[...this._held.values()].map(h => h.promise)]);
            }
        })();
        Promise.race([flushed, deadline]).then(() => {
            clearTimeout(timer);
            this._stopped = true;
            // what is still queued or in flight is lost. Events still held for a
            // tag read are not counted: nobody knows yet that their bucket is indexed.
            const lost = this._queue.length + this._inflightCount;
            if (lost > 0) {
                this._drop(lost, 'closed');
                this._queue = [];
            }
            if (this._heldCount > 0) {
                this.log.info('indexing events not resolved at close', { held: this._heldCount });
            }
            if (!this._producer) {
                return cb();
            }
            return this._producer.close(() => cb());
        });
    }

    /**
     * Same test as the notification extension: entries of the bucket metastore
     * are bucket attribute changes.
     * @param {string} bucket - bucket
     * @param {string} key - key
     * @return {boolean} true if bucket entry
     */
    _isBucketEntry(bucket, key) {
        return (bucket.toLowerCase() === this.indexingConfig.bucketMetastore && !!key) || key === undefined;
    }

    _getBucketAttributes(value) {
        if (value && value.attributes) {
            const { error, result } = safeJsonParse(value.attributes);
            return error ? undefined : result;
        }
        return undefined;
    }

    /**
     * Keep the tag state of the bucket from a bucket entry of the log.
     * @param {string} bucket - key of the entry: the bucket name
     * @param {Object} value - decoded log entry value
     * @return {undefined}
     */
    _processBucketEntry(bucket, value) {
        const attributes = this._getBucketAttributes(value);
        if (!attributes) {
            // bucket deleted
            this._tagResolver.remove(bucket);
            return;
        }
        this._tagResolver.update(attributes.name || bucket, attributes.tags);
    }

    /**
     * @param {Object} value - object metadata
     * @param {Object} [overheadFields] - extra fields
     * @param {string} emittedAt - ISO time of the emission
     * @return {string} ISO time the store says the change happened, or the
     * emission time when the entry carries none (deletes in the raft log)
     */
    _getEventTime(value, overheadFields, emittedAt) {
        const raw = overheadFields?.opTimestamp || overheadFields?.commitTimestamp || value['last-modified'];
        const date = raw ? new Date(raw) : null;
        return date && !Number.isNaN(date.getTime()) ? date.toISOString() : emittedAt;
    }

    /**
     * @param {string} bucket - bucket
     * @param {string} key - key as logged (with the version id, if any)
     * @param {Object} value - object metadata
     * @param {string} type - 'put' or 'del'
     * @param {Object} [overheadFields] - extra fields
     * @return {Object} envelope, version 1
     */
    _buildEnvelope(bucket, key, value, type, overheadFields) {
        const emittedAt = new Date().toISOString();
        const originOp = overheadFields?.originOp || value.originOp || '';
        // 'del' from the raft log, 'delete' from the MongoDB and Kafka log sources
        const deleted =
            type === 'del' ||
            type === 'delete' ||
            value.isDeleteMarker === true ||
            originOp.startsWith('s3:ObjectRemoved');
        let versionId = getEncodedVersionId(value);
        if (!versionId) {
            // a delete of one version has no value: the version is in the key,
            // an empty one being the null version
            const keyVersionId = extractVersionId(key);
            if (keyVersionId !== null) {
                versionId = keyVersionId === '' ? 'null' : encodeVersionId(keyVersionId);
            }
        }
        const etag = value['content-md5'];
        // the envelope field names are snake_case by contract (README)
        /* eslint-disable camelcase */
        return {
            v: constants.envelopeVersion,
            source: constants.envelopeSource,
            bucket,
            key: extractBaseKey(key),
            hint: deleted ? hints.deleted : hints.changed,
            ...(versionId && { version_id: versionId }),
            ...(etag && { etag }),
            event_time: this._getEventTime(value, overheadFields, emittedAt),
            emitted_at: emittedAt,
        };
        /* eslint-enable camelcase */
    }

    _buildMessage(bucket, key, value, type, overheadFields) {
        const envelope = this._buildEnvelope(bucket, key, value, type, overheadFields);
        const headers = traceHeadersFromEntry(value) || [];
        headers.push({ [constants.sourceHeader]: constants.envelopeSource });
        // the key is the raw `<bucket>/<key>`, not URL-encoded as
        // QueuePopulatorExtension.publish() does: every producer of the stack
        // must hash the same bytes. All the messages for one object share it,
        // whatever the version, to keep them in one partition.
        return { key: `${bucket}/${envelope.key}`, message: JSON.stringify(envelope), headers };
    }

    /**
     * Count and, at most once a minute, log (counts only) the messages lost.
     * @param {number} count - messages dropped
     * @param {string} reason - queue_full, holding_full, lookup_failed,
     * producer_not_ready, send_failed or closed
     * @return {undefined}
     */
    _drop(count, reason) {
        this._stats.dropped += count;
        this._stats.droppedByReason[reason] = (this._stats.droppedByReason[reason] || 0) + count;
        messagesTotal.inc({ status: 'dropped' }, count);
        droppedTotal.inc({ reason }, count);
        const now = Date.now();
        if (now - this._lastWarn.time >= WARN_INTERVAL_MS) {
            this.log.warn('indexing messages dropped', {
                droppedSinceLastWarning: this._stats.dropped - this._lastWarn.dropped,
                droppedTotal: this._stats.dropped,
                queued: this._queue.length,
                producerReady: this._producer?.isReady?.() === true,
            });
            this._lastWarn = { time: now, dropped: this._stats.dropped };
        }
    }

    /**
     * Queue the message of an object entry, without any wait: the decision
     * "is the bucket indexed" is taken here when known, else when the read of
     * the bucket tags is done, in the background and in log order.
     * @param {string} bucket - bucket
     * @param {string} key - key as logged
     * @param {Object} value - decoded object metadata
     * @param {string} type - 'put' or 'del'
     * @param {Object} [overheadFields] - extra fields
     * @return {undefined}
     */
    _enqueueObjectEntry(bucket, key, value, type, overheadFields) {
        // a versioned write logs a master and a version entry: keep the version
        // one. A placeholder (PHD) master is bookkeeping, not an object change.
        if (isShadowedMaster(key, value) || value.isPHD) {
            return;
        }
        const held = this._held.get(bucket);
        const known = held ? undefined : this._tagResolver.getCached(bucket);
        if (!held && (known === false || (known === undefined && !this._tagResolver.canLookup()))) {
            return;
        }
        const message = this._buildMessage(bucket, key, value, type, overheadFields);
        if (known === true) {
            this._enqueue(message);
            return;
        }
        // the tags are being read (or about to be): hold the event, in order
        if (this._stopped || this._heldCount >= this.indexingConfig.maxHeld) {
            this._drop(1, this._stopped ? 'closed' : 'holding_full');
            return;
        }
        if (held) {
            held.items.push(message);
        } else {
            const entry = { items: [message], promise: null };
            this._held.set(bucket, entry);
            entry.promise = this._tagResolver.resolve(bucket).then(({ tagged, failed }) => {
                this._held.delete(bucket);
                this._heldCount -= entry.items.length;
                if (failed) {
                    this._drop(entry.items.length, 'lookup_failed');
                } else if (tagged) {
                    entry.items.forEach(item => this._enqueue(item));
                }
            });
        }
        this._heldCount += 1;
    }

    _enqueue(message) {
        if (this._stopped || this._queue.length >= this.indexingConfig.maxQueued) {
            this._drop(1, this._stopped ? 'closed' : 'queue_full');
            return;
        }
        this._queue.push(message);
        this._scheduleDrain();
    }

    _scheduleDrain() {
        if (this._draining || this._queue.length === 0) {
            return;
        }
        this._draining = (async () => {
            await new Promise(resolve => setImmediate(resolve));
            await this._drain();
        })()
            .catch(err => {
                this.log.error('error in the indexing sender', { error: err.message });
            })
            .finally(() => {
                this._draining = null;
                this._scheduleDrain();
            });
    }

    async _drain() {
        while (this._queue.length > 0 && !this._stopped) {
            await this._sendWithRetries(this._queue.splice(0, this.indexingConfig.sendBatchSize));
        }
    }

    async _sendWithRetries(batch) {
        const { sendRetries, sendRetryDelayMs } = this.indexingConfig;
        this._inflightCount = batch.length;
        let lastError;
        for (let attempt = 0; attempt <= sendRetries; attempt++) {
            try {
                await this._sendOnce(batch);
                if (this._stopped) {
                    // closed meanwhile: the batch was counted as lost
                    return;
                }
                this._inflightCount = 0;
                this._stats.sent += batch.length;
                messagesTotal.inc({ status: 'sent' }, batch.length);
                return;
            } catch (err) {
                lastError = err;
                this.log.debug('indexing batch not delivered', { attempt, size: batch.length, error: err.message });
                if (this._stopped) {
                    return;
                }
                if (attempt < sendRetries) {
                    await sleep(sendRetryDelayMs * 2 ** attempt);
                    if (this._stopped) {
                        return;
                    }
                }
            }
        }
        this._inflightCount = 0;
        const notReady = lastError?.message === 'producer not ready';
        if (!notReady) {
            // one line for the batch, with the count: never one per message
            this.log.error('indexing batch dropped', { count: batch.length, error: lastError?.message });
        }
        this._drop(batch.length, notReady ? 'producer_not_ready' : 'send_failed');
    }

    _sendOnce(batch) {
        return new Promise((resolve, reject) => {
            if (!this._producer) {
                return reject(new Error('no producer'));
            }
            if (this._producer.isReady?.() === false) {
                // not connected yet or lost: the batch is retried, then dropped
                // and counted, without the producer logging an error per call
                return reject(new Error('producer not ready'));
            }
            // librdkafka gives up on a message after sendTimeoutMs (message.timeout.ms):
            // this timer only fires a little later, so a timed-out batch is no longer
            // in its queue when it is sent again
            const timer = setTimeout(
                () => reject(new Error('delivery timed out')),
                this.indexingConfig.sendTimeoutMs + SEND_TIMEOUT_GRACE_MS,
            );
            // a late report after the timeout is ignored: Promise settles once
            return this._producer.send(batch, err => {
                clearTimeout(timer);
                return err ? reject(err) : resolve();
            });
        });
    }

    /**
     * Cheap and synchronous: it never waits for Kafka or for bucketd, and
     * never fails, so it cannot delay or abort the batch of the populator.
     * @param {Object} entry - log entry
     * @param {function} cb - callback
     * @return {undefined}
     */
    filterAsync(entry, cb) {
        try {
            this._filter(entry);
        } catch (err) {
            this.log.error('error processing a log entry in the indexing extension', { error: err.message });
        }
        return cb();
    }

    _filter(entry) {
        const { bucket, key, type, overheadFields } = entry;
        const { error, result } = safeJsonParse(entry.value || '{}');
        if (error) {
            this.log.error('could not parse log entry', {
                bucket,
                valueLength: typeof entry.value === 'string' ? entry.value.length : undefined,
                // not error.message: it quotes the start of the value
                error: error.name,
            });
            return;
        }
        // ignore mpu's (their parts live in a shadow bucket), entries with no
        // bucket and internal buckets
        if (
            !bucket ||
            bucket.startsWith(mpuBucketPrefix) ||
            (key && key.startsWith(mpuBucketPrefix)) ||
            bucket.includes('..')
        ) {
            return;
        }
        if (result && this._isBucketEntry(bucket, key)) {
            this._processBucketEntry(key || bucket, result);
            return;
        }
        if (key && result) {
            this._enqueueObjectEntry(bucket, key, result, type, overheadFields);
        }
    }
}

module.exports = IndexingQueuePopulator;
