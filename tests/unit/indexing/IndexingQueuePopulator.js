const assert = require('assert');
const sinon = require('sinon');
const werelogs = require('werelogs');
const { versioning } = require('@scality/arsenal');

const IndexingQueuePopulator = require('../../../extensions/indexing/IndexingQueuePopulator');
const { indexingConfigValidator } = require('../../../extensions/indexing/IndexingConfigValidator');

const logger = new werelogs.Logger('IndexingQueuePopulator:test');

const VID = '98500086134471999999RG001  0';
const ENCODED_VID = versioning.VersionID.encode(VID);
const VID_SEP = versioning.VersioningConstants.VersionId.Separator;
const ETAG = 'd41d8cd98f00b204e9800998ecf8427e';
const TAG = { Key: 'indexing', Value: 'enabled' };

const baseConfig = {
    kafka: { hosts: 'localhost:9092' },
    sendRetries: 0,
    sendRetryDelayMs: 0,
    sendTimeoutMs: 200,
    lookupTimeoutMs: 200,
    closeTimeoutMs: 200,
};
const config = indexingConfigValidator({}, baseConfig);
const makeConfig = extra => indexingConfigValidator({}, { ...baseConfig, ...extra });

function bucketEntry(name, tags, type = 'put') {
    return {
        bucket: '__metastore',
        key: name,
        type,
        value: type === 'del' ? undefined : JSON.stringify({ attributes: JSON.stringify({ name, tags }) }),
    };
}

function objectEntry(bucket, key, value, type = 'put', overheadFields = undefined) {
    return { bucket, key, type, value: JSON.stringify(value), overheadFields };
}

describe('IndexingQueuePopulator ::', () => {
    let populator;
    let send;

    // wait until the background sender is idle
    async function flush() {
        while (populator._queue.length > 0 || populator._draining || populator._held?.size > 0) {
            await new Promise(resolve => setTimeout(resolve, 2));
        }
    }

    // run the entries through the filter, in order, as the log reader does,
    // then wait for the sender
    async function filter(...entries) {
        for (const entry of entries) {
            await new Promise((resolve, reject) =>
                populator.filterAsync(entry, err => (err ? reject(err) : resolve())),
            );
        }
        await flush();
    }

    function messages() {
        return send
            .getCalls()
            .flatMap(call => call.args[0])
            .map(entry => ({ key: entry.key, headers: entry.headers, envelope: JSON.parse(entry.message) }));
    }

    beforeEach(() => {
        populator = new IndexingQueuePopulator({ config, logger });
        send = sinon.stub().callsArg(1);
        populator._producer = { send };
    });

    afterEach(() => sinon.restore());

    describe('untagged bucket ::', () => {
        it('should emit nothing for a bucket without the tag', async () => {
            await filter(bucketEntry('docs', []), objectEntry('docs', 'a.md', { 'content-md5': ETAG }));
            assert(send.notCalled);
        });

        it('should emit nothing for another tag or another value', async () => {
            await filter(
                bucketEntry('docs', [
                    { Key: 'indexing', Value: 'disabled' },
                    { Key: 'team', Value: 'enabled' },
                ]),
                objectEntry('docs', 'a.md', { 'content-md5': ETAG }),
            );
            assert(send.notCalled);
        });

        it('should emit nothing for a bucket never seen in the log when there is no lookup', async () => {
            await filter(objectEntry('unknown', 'a.md', { 'content-md5': ETAG }));
            assert(send.notCalled);
        });
    });

    describe('tagged bucket ::', () => {
        beforeEach(() => filter(bucketEntry('docs', [TAG])));

        it('should emit a changed hint for a put, with the envelope fields and the message key', async () => {
            await filter(
                objectEntry('docs', 'guides/install.md', {
                    'content-md5': ETAG,
                    'last-modified': '2026-12-10T01:00:00.000Z',
                    'originOp': 's3:ObjectCreated:Put',
                }),
            );
            const [msg] = messages();
            assert.strictEqual(send.callCount, 1);
            assert.strictEqual(msg.key, 'docs/guides/install.md');
            const { envelope } = msg;
            assert.deepStrictEqual(Object.keys(envelope).sort(), [
                'bucket',
                'emitted_at',
                'etag',
                'event_time',
                'hint',
                'key',
                'source',
                'v',
            ]);
            assert.strictEqual(envelope.v, 1);
            assert.strictEqual(envelope.source, 'oplog');
            assert.strictEqual(envelope.bucket, 'docs');
            assert.strictEqual(envelope.key, 'guides/install.md');
            assert.strictEqual(envelope.hint, 'changed');
            assert.strictEqual(envelope.etag, ETAG);
            assert.strictEqual(envelope.event_time, '2026-12-10T01:00:00.000Z');
            assert(!Number.isNaN(Date.parse(envelope.emitted_at)));
            assert(msg.headers.some(h => h['s3index-source'] === 'oplog'));
        });

        it('should take the event time from the oplog timestamp when the entry has one', async () => {
            await filter(
                objectEntry('docs', 'a.md', { 'last-modified': '2020-01-01T00:00:00.000Z' }, 'put', {
                    opTimestamp: '2026-12-10T02:00:00.000Z',
                }),
            );
            assert.strictEqual(messages()[0].envelope.event_time, '2026-12-10T02:00:00.000Z');
        });

        it('should keep the key as is, not URL-encoded, for the partitioner', async () => {
            await filter(objectEntry('docs', 'my docs/été 1.md', { 'content-md5': ETAG }));
            const [msg] = messages();
            assert.strictEqual(msg.key, 'docs/my docs/été 1.md');
            assert.strictEqual(msg.envelope.key, 'my docs/été 1.md');
        });

        it('should give the same message key to a version and to the master of one object', async () => {
            await filter(
                objectEntry('docs', 'a.md', { 'content-md5': ETAG }),
                objectEntry('docs', `a.md${VID_SEP}${VID}`, { 'versionId': VID, 'content-md5': ETAG }),
            );
            const [first, second] = messages();
            assert.strictEqual(first.key, second.key);
        });

        it('should pass the trace context of the entry as headers', async () => {
            await filter(
                objectEntry('docs', 'a.md', {
                    'content-md5': ETAG,
                    'traceContext': { traceparent: '00-abc-def-01', tracestate: 'k=v' },
                }),
            );
            const { headers } = messages()[0];
            assert(headers.some(h => h.traceparent === '00-abc-def-01'));
            assert(headers.some(h => h.tracestate === 'k=v'));
        });

        it('should emit one hint for an overwrite of a versioned object, from the version key', async () => {
            const value = { 'versionId': VID, 'content-md5': ETAG };
            await filter(
                // a versioned write logs the master and the version
                objectEntry('docs', 'a.md', value),
                objectEntry('docs', `a.md${VID_SEP}${VID}`, value),
            );
            assert.strictEqual(send.callCount, 1);
            const { envelope } = messages()[0];
            assert.strictEqual(envelope.hint, 'changed');
            assert.strictEqual(envelope.key, 'a.md');
            assert.strictEqual(envelope.version_id, ENCODED_VID);
        });

        it('should emit a hint for each overwrite of a non-versioned object', async () => {
            await filter(
                objectEntry('docs', 'a.md', { 'content-md5': ETAG }),
                objectEntry('docs', 'a.md', { 'content-md5': 'ffffffffffffffffffffffffffffffff' }),
            );
            const [first, second] = messages();
            assert.strictEqual(messages().length, 2);
            assert.strictEqual(first.envelope.version_id, undefined);
            assert.strictEqual(first.envelope.etag, ETAG);
            assert.strictEqual(second.envelope.etag, 'ffffffffffffffffffffffffffffffff');
            assert.strictEqual(first.key, second.key);
        });

        it('should emit a deleted hint for a delete', async () => {
            await filter({ bucket: 'docs', key: 'a.md', type: 'del', value: undefined });
            const { envelope, key } = messages()[0];
            assert.strictEqual(envelope.hint, 'deleted');
            assert.strictEqual(envelope.key, 'a.md');
            assert.strictEqual(envelope.version_id, undefined);
            assert.strictEqual(key, 'docs/a.md');
            // no time in the entry: the emission time stands in
            assert.strictEqual(envelope.event_time, envelope.emitted_at);
        });

        it('should emit a deleted hint for the "delete" type of the MongoDB and Kafka log sources', async () => {
            await filter(objectEntry('docs', 'a.md', { 'content-md5': ETAG }, 'delete'));
            assert.strictEqual(messages()[0].envelope.hint, 'deleted');
        });

        it('should emit a deleted hint, with the base key, for a delete of one version', async () => {
            await filter({ bucket: 'docs', key: `a.md${VID_SEP}${VID}`, type: 'del', value: undefined });
            const { envelope, key } = messages()[0];
            assert.strictEqual(envelope.hint, 'deleted');
            assert.strictEqual(envelope.key, 'a.md');
            assert.strictEqual(envelope.version_id, ENCODED_VID);
            assert.strictEqual(key, 'docs/a.md');
        });

        it('should address a delete of the null version, logged under a null key, as "null"', async () => {
            await filter({ bucket: 'docs', key: `a.md${VID_SEP}`, type: 'del', value: undefined });
            assert.strictEqual(messages()[0].envelope.version_id, 'null');
        });

        it('should emit a deleted hint for a delete marker', async () => {
            await filter(
                objectEntry('docs', `a.md${VID_SEP}${VID}`, {
                    versionId: VID,
                    isDeleteMarker: true,
                    originOp: 's3:ObjectRemoved:DeleteMarkerCreated',
                }),
            );
            const { envelope } = messages()[0];
            assert.strictEqual(envelope.hint, 'deleted');
            assert.strictEqual(envelope.version_id, ENCODED_VID);
            assert.strictEqual(envelope.etag, undefined);
        });

        it('should address a null version as "null"', async () => {
            await filter(objectEntry('docs', 'a.md', { 'versionId': VID, 'isNull': true, 'content-md5': ETAG }));
            assert.strictEqual(send.callCount, 1);
            assert.strictEqual(messages()[0].envelope.version_id, 'null');
        });

        it('should emit for a null version stored under a null key', async () => {
            await filter(objectEntry('docs', `a.md${VID_SEP}`, { versionId: VID, isNull: true, isNull2: true }));
            assert.strictEqual(messages()[0].envelope.key, 'a.md');
            assert.strictEqual(messages()[0].envelope.version_id, 'null');
        });

        it('should emit a changed hint for a metadata-only update, with the same etag', async () => {
            const value = { 'versionId': VID, 'content-md5': ETAG };
            await filter(
                objectEntry('docs', `a.md${VID_SEP}${VID}`, { ...value, originOp: 's3:ObjectCreated:Put' }),
                objectEntry('docs', `a.md${VID_SEP}${VID}`, { ...value, originOp: 's3:ObjectTagging:Put' }),
            );
            const [put, update] = messages();
            assert.strictEqual(update.envelope.hint, 'changed');
            assert.strictEqual(update.envelope.etag, put.envelope.etag);
            assert.strictEqual(update.envelope.version_id, put.envelope.version_id);
        });

        it('should ignore a placeholder master, with or without a version id', async () => {
            await filter(
                objectEntry('docs', 'a.md', { versionId: VID, isPHD: true }),
                objectEntry('docs', 'b.md', { isPHD: true }),
            );
            assert(send.notCalled);
        });

        it('should ignore multipart upload entries, internal buckets and unparseable values', async () => {
            await filter(
                objectEntry('docs', 'mpuShadowBucketdocs/x', { 'content-md5': ETAG }),
                objectEntry('users..bucket', 'a.md', { 'content-md5': ETAG }),
                { bucket: 'docs', key: 'a.md', type: 'put', value: '}{' },
                { key: 'a.md', type: 'put', value: '{}' },
            );
            assert(send.notCalled);
        });

        it('should skip ".." in a bucket name and the multipart prefix in a key, as notification does', async () => {
            await filter(
                objectEntry('users..bucket', 'docs', { 'content-md5': ETAG }),
                objectEntry('docs', 'mpuShadowBucket-notes.txt', { 'content-md5': ETAG }),
            );
            assert(send.notCalled);
        });

        it('should emit one changed hint for a completed multipart upload', async () => {
            await filter(
                objectEntry('docs', 'big.bin', {
                    'content-md5': 'abc-3',
                    'originOp': 's3:ObjectCreated:CompleteMultipartUpload',
                }),
            );
            const [msg] = messages();
            assert.strictEqual(messages().length, 1);
            assert.strictEqual(msg.key, 'docs/big.bin');
            assert.strictEqual(msg.envelope.hint, 'changed');
            assert.strictEqual(msg.envelope.etag, 'abc-3');
        });

        it('should ignore the parts of a multipart upload, kept in a shadow bucket, without a lookup', async () => {
            const lookup = sinon.stub().resolves([TAG]);
            populator._tagResolver._lookup = lookup;
            await filter(
                objectEntry('mpuShadowBucketdocs', 'overview..|..2fe2c8e5b4f1', { 'content-md5': ETAG }),
                objectEntry('mpuShadowBucketdocs', '2fe2c8e5b4f1..|..00001', { 'content-md5': ETAG }),
            );
            assert(send.notCalled);
            assert(lookup.notCalled);
        });

        it('should log the size, not the content, of an unparseable value', async () => {
            const error = sinon.spy(populator.log, 'error');
            await filter({ bucket: 'docs', key: 'secret-key.md', type: 'put', value: '}{secret' });
            assert(error.calledOnce);
            assert.strictEqual(error.firstCall.args[1].valueLength, 8);
            assert(!JSON.stringify(error.firstCall.args).includes('secret'));
        });
    });

    describe('tag changes ::', () => {
        it('should stop emitting once the tag is removed', async () => {
            await filter(bucketEntry('docs', [TAG]), objectEntry('docs', 'a.md', {}));
            assert.strictEqual(send.callCount, 1);
            await filter(bucketEntry('docs', []), objectEntry('docs', 'b.md', {}));
            assert.strictEqual(send.callCount, 1);
        });

        it('should start emitting once the tag is set', async () => {
            await filter(bucketEntry('docs', []), objectEntry('docs', 'a.md', {}));
            assert(send.notCalled);
            await filter(bucketEntry('docs', [TAG]), objectEntry('docs', 'b.md', {}));
            assert.strictEqual(send.callCount, 1);
        });

        it('should stop emitting when the bucket is deleted', async () => {
            await filter(
                bucketEntry('docs', [TAG]),
                bucketEntry('docs', undefined, 'del'),
                objectEntry('docs', 'a.md', {}),
            );
            assert(send.notCalled);
        });

        it('should use the tag key and value of the configuration', async () => {
            const custom = indexingConfigValidator(
                {},
                { kafka: { hosts: 'h:9092' }, tag: { key: 'vector', value: 'yes' } },
            );
            populator = new IndexingQueuePopulator({ config: custom, logger });
            populator._producer = { send };
            await filter(bucketEntry('docs', [TAG]), objectEntry('docs', 'a.md', {}));
            assert(send.notCalled);
            await filter(bucketEntry('docs', [{ Key: 'vector', Value: 'yes' }]), objectEntry('docs', 'a.md', {}));
            assert.strictEqual(send.callCount, 1);
        });
    });

    describe('buckets tagged before the reader started ::', () => {
        function withLookup(lookup) {
            populator = new IndexingQueuePopulator({ config, logger });
            populator._producer = { send };
            populator._tagResolver._lookup = lookup;
        }

        it('should read the tags of a bucket not seen in the log, once', async () => {
            const lookup = sinon.stub().resolves([TAG]);
            withLookup(lookup);
            await filter(objectEntry('old', 'a.md', {}), objectEntry('old', 'b.md', {}));
            assert.strictEqual(messages().length, 2);
            assert.strictEqual(lookup.callCount, 1);
        });

        it('should not emit for an untagged bucket and remember it', async () => {
            const lookup = sinon.stub().resolves([]);
            withLookup(lookup);
            await filter(objectEntry('old', 'a.md', {}), objectEntry('old', 'b.md', {}));
            assert(send.notCalled);
            assert.strictEqual(lookup.callCount, 1);
        });

        it('should not emit for a bucket that does not exist', async () => {
            withLookup(sinon.stub().resolves(null));
            await filter(objectEntry('gone', 'a.md', {}));
            assert(send.notCalled);
        });

        it('should treat the bucket as not indexed, without caching, when the lookup fails', async () => {
            const lookup = sinon.stub().rejects(new Error('bucketd down'));
            withLookup(lookup);
            await filter(objectEntry('old', 'a.md', {}));
            assert(send.notCalled);
            assert.strictEqual(populator.getStatus().bucketLookupFailures, 1);
            await filter(objectEntry('old', 'b.md', {}));
            assert.strictEqual(lookup.callCount, 2);
        });

        it('should treat the bucket as not indexed when the lookup times out', async () => {
            const lookup = sinon.stub().returns(new Promise(() => {}));
            withLookup(lookup);
            await filter(objectEntry('old', 'a.md', {}));
            assert(send.notCalled);
            assert.strictEqual(populator.getStatus().bucketLookupFailures, 1);
        });

        it('should not block the filter, nor delay a tagged bucket, while a lookup runs', async () => {
            let release;
            withLookup(
                sinon.stub().callsFake(
                    () =>
                        new Promise(resolve => {
                            release = () => resolve([TAG]);
                        }),
                ),
            );
            await filter(bucketEntry('docs', [TAG]));
            const before = Date.now();
            await new Promise(resolve => populator.filterAsync(objectEntry('old', 'first.md', {}), resolve));
            await new Promise(resolve => populator.filterAsync(objectEntry('docs', 'second.md', {}), resolve));
            assert(Date.now() - before < 100);
            await new Promise(resolve => setTimeout(resolve, 20));
            // the tagged bucket went out while the other one waits in the holding list
            assert.deepStrictEqual(
                messages().map(m => m.envelope.key),
                ['second.md'],
            );
            assert.strictEqual(populator.getStatus().held, 1);
            release();
            await flush();
            assert.deepStrictEqual(
                messages().map(m => m.envelope.key),
                ['second.md', 'first.md'],
            );
        });

        it('should keep the log order of one bucket whose lookup is running', async () => {
            let release;
            withLookup(
                sinon.stub().callsFake(
                    () =>
                        new Promise(resolve => {
                            release = () => resolve([TAG]);
                        }),
                ),
            );
            await new Promise(resolve => populator.filterAsync(objectEntry('old', 'a.md', {}), resolve));
            await new Promise(resolve => populator.filterAsync(objectEntry('old', 'b.md', {}), resolve));
            release();
            // a third entry arrives once the answer is known but before the held ones moved
            await new Promise(resolve => setImmediate(resolve));
            await new Promise(resolve => populator.filterAsync(objectEntry('old', 'c.md', {}), resolve));
            await flush();
            assert.deepStrictEqual(
                messages().map(m => m.envelope.key),
                ['a.md', 'b.md', 'c.md'],
            );
        });

        it('should not let a bucket whose lookup never answers push out a tagged one', async () => {
            populator = new IndexingQueuePopulator({ config: makeConfig({ maxHeld: 2, maxQueued: 5 }), logger });
            populator._producer = { send };
            populator._tagResolver._lookup = sinon.stub().returns(new Promise(() => {}));
            await filter(bucketEntry('docs', [TAG]));
            for (let i = 0; i < 6; i++) {
                populator.filterAsync(objectEntry('cold', `c${i}.md`, {}), () => {});
            }
            for (let i = 0; i < 3; i++) {
                populator.filterAsync(objectEntry('docs', `d${i}.md`, {}), () => {});
            }
            await new Promise(resolve => setTimeout(resolve, 30));
            assert.strictEqual(messages().filter(m => m.key.startsWith('docs/')).length, 3);
            const status = populator.getStatus();
            assert.strictEqual(status.held, 2);
            assert.strictEqual(status.droppedByReason.holding_full, 4);
            populator._stopped = true;
        });

        it('should not count the events of a bucket that turned out untagged as lost at close', done => {
            withLookup(sinon.stub().resolves([]));
            populator._producer = { send, close: cb => cb() };
            populator.filterAsync(objectEntry('old', 'a.md', {}), () => {});
            populator.close(() => {
                assert.strictEqual(populator.getStatus().dropped, 0);
                done();
            });
        });

        it('should count the events of a bucket whose first lookup failed, with the reason', async () => {
            withLookup(sinon.stub().rejects(new Error('bucketd down')));
            await filter(objectEntry('old', 'a.md', {}), objectEntry('old', 'b.md', {}));
            assert(send.notCalled);
            assert.strictEqual(populator.getStatus().droppedByReason.lookup_failed, 2);
        });

        it('should prefer a log entry that arrives while the lookup is running', async () => {
            let release;
            const lookup = sinon.stub().callsFake(
                () =>
                    new Promise(resolve => {
                        release = () => resolve([TAG]);
                    }),
            );
            withLookup(lookup);
            await new Promise(resolve => populator.filterAsync(objectEntry('old', 'a.md', {}), resolve));
            await new Promise(resolve => setImmediate(resolve));
            // the tag was removed after the state the lookup is about to return
            populator._processBucketEntry('old', { attributes: JSON.stringify({ name: 'old', tags: [] }) });
            release();
            await flush();
            assert(send.notCalled);
        });
    });
    describe('tag state expires, so a tag change on another raft session is noticed ::', () => {
        let clock;
        const withLookup = (lookup, extra) => {
            populator = new IndexingQueuePopulator({ config: makeConfig(extra), logger });
            populator._producer = { send };
            populator._tagResolver._lookup = lookup;
        };

        beforeEach(() => {
            clock = sinon.useFakeTimers({ now: Date.now(), toFake: ['Date'] });
        });

        afterEach(() => clock.restore());

        it('should default to 60 seconds and accept another value', () => {
            assert.strictEqual(config.tagCacheTtlMs, 60000);
            assert.strictEqual(makeConfig({ tagCacheTtlMs: 5000 }).tagCacheTtlMs, 5000);
        });

        it('should read the tags again after the time to live: tag removed elsewhere', async () => {
            const lookup = sinon.stub().resolves([]);
            withLookup(lookup);
            await filter(bucketEntry('docs', [TAG]), objectEntry('docs', 'a.md', {}));
            assert.strictEqual(messages().length, 1);
            assert.strictEqual(lookup.callCount, 0);
            clock.tick(61000);
            // the first entry after the expiry goes out on the last known answer and starts the read
            await filter(objectEntry('docs', 'b.md', {}));
            await new Promise(resolve => setImmediate(resolve));
            assert.strictEqual(lookup.callCount, 1);
            await filter(objectEntry('docs', 'c.md', {}));
            assert.deepStrictEqual(
                messages().map(m => m.envelope.key),
                ['a.md', 'b.md'],
            );
        });

        it('should read the tags again after the time to live: tag set elsewhere', async () => {
            const lookup = sinon.stub().resolves([TAG]);
            withLookup(lookup);
            await filter(bucketEntry('docs', []), objectEntry('docs', 'a.md', {}));
            assert(send.notCalled);
            clock.tick(61000);
            await filter(objectEntry('docs', 'b.md', {}));
            await new Promise(resolve => setImmediate(resolve));
            await filter(objectEntry('docs', 'c.md', {}));
            assert.deepStrictEqual(
                messages().map(m => m.envelope.key),
                ['c.md'],
            );
        });

        it('should keep the last answer when the read fails, count it and retry with a backoff', async () => {
            const lookup = sinon.stub().rejects(new Error('bucketd down'));
            withLookup(lookup);
            await filter(bucketEntry('docs', [TAG]));
            clock.tick(61000);
            await filter(objectEntry('docs', 'a.md', {}));
            await new Promise(resolve => setImmediate(resolve));
            assert.strictEqual(lookup.callCount, 1);
            assert.strictEqual(populator.getStatus().tagRefreshFailures, 1);
            // still published on the last known answer, nothing dropped
            await filter(objectEntry('docs', 'b.md', {}));
            assert.strictEqual(messages().length, 2);
            assert.strictEqual(populator.getStatus().dropped, 0);
            // not asked again at once
            assert.strictEqual(lookup.callCount, 1);
            clock.tick(1500);
            await filter(objectEntry('docs', 'c.md', {}));
            await new Promise(resolve => setImmediate(resolve));
            assert.strictEqual(lookup.callCount, 2);
            // the wait grows
            clock.tick(1500);
            await filter(objectEntry('docs', 'd.md', {}));
            await new Promise(resolve => setImmediate(resolve));
            assert.strictEqual(lookup.callCount, 2);
            assert.strictEqual(messages().length, 4);
        });

        it('should not hold the entries of a bucket whose answer is only being refreshed', async () => {
            withLookup(sinon.stub().returns(new Promise(() => {})), { lookupTimeoutMs: 60000 });
            await filter(bucketEntry('docs', [TAG]));
            clock.tick(61000);
            await filter(objectEntry('docs', 'a.md', {}));
            assert.strictEqual(messages().length, 1);
            assert.strictEqual(populator.getStatus().held, 0);
        });

        it('should not read the tags again before the time to live', async () => {
            const lookup = sinon.stub().resolves([]);
            withLookup(lookup);
            await filter(bucketEntry('docs', [TAG]));
            clock.tick(59000);
            await filter(objectEntry('docs', 'a.md', {}));
            assert.strictEqual(lookup.callCount, 0);
            assert.strictEqual(messages().length, 1);
        });

        it('should keep the state of a log entry for good when the log source has no lookup', async () => {
            await filter(bucketEntry('docs', [TAG]));
            clock.tick(10 * 60000);
            await filter(objectEntry('docs', 'a.md', {}));
            assert.strictEqual(messages().length, 1);
        });
    });

    describe('delivery is best effort and never blocks the filter ::', () => {
        it('should drop and count, with no error line per message, while the producer is not ready', async () => {
            const error = sinon.spy(populator.log, 'error');
            const notReady = sinon.stub().callsArg(1);
            populator._producer = { send: notReady, isReady: () => false };
            await filter(bucketEntry('docs', [TAG]));
            for (let i = 0; i < 20; i++) {
                await filter(objectEntry('docs', `f${i}.md`, {}));
            }
            assert(notReady.notCalled);
            assert.strictEqual(populator.getStatus().dropped, 20);
            assert.strictEqual(populator.getStatus().droppedByReason.producer_not_ready, 20);
            assert(error.notCalled);
        });

        it('should log one error line, with the count, for a failed batch of many messages', async () => {
            populator = new IndexingQueuePopulator({ config: makeConfig({ sendBatchSize: 50 }), logger });
            send = sinon.stub().callsArgWith(1, new Error('broker down'));
            populator._producer = { send };
            const error = sinon.spy(populator.log, 'error');
            await filter(bucketEntry('docs', [TAG]));
            for (let i = 0; i < 30; i++) {
                populator.filterAsync(objectEntry('docs', `f${i}.md`, {}), () => {});
            }
            await filter();
            const lines = error.args.filter(a => a[0] === 'indexing batch dropped');
            assert.strictEqual(lines.length, 1);
            assert.strictEqual(lines[0][1].count, 30);
            assert(!JSON.stringify(error.args).includes('f1.md'));
        });

        it('should count what is dropped with its reason: queue full, send failed', async () => {
            populator = new IndexingQueuePopulator({ config: makeConfig({ maxQueued: 1, sendBatchSize: 1 }), logger });
            send = sinon.stub().callsArgWith(1, new Error('broker down'));
            populator._producer = { send };
            await filter(bucketEntry('docs', [TAG]));
            for (let i = 0; i < 3; i++) {
                populator.filterAsync(objectEntry('docs', `f${i}.md`, {}), () => {});
            }
            await filter();
            const { droppedByReason } = populator.getStatus();
            assert.strictEqual(droppedByReason.queue_full, 2);
            assert.strictEqual(droppedByReason.send_failed, 1);
        });

        it('should warn about drops at most once a minute', async () => {
            const clock = sinon.useFakeTimers({ now: Date.now(), toFake: ['Date'] });
            try {
                const warn = sinon.spy(populator.log, 'warn');
                populator._producer = null;
                await filter(objectEntry('docs', 'a.md', {}));
                await filter(objectEntry('docs', 'b.md', {}));
                assert.strictEqual(warn.callCount, 1);
                clock.tick(61000);
                await filter(objectEntry('docs', 'c.md', {}));
                assert.strictEqual(warn.callCount, 2);
                assert.strictEqual(warn.secondCall.args[1].droppedSinceLastWarning, 2);
            } finally {
                clock.restore();
            }
        });

        it('should give the producer the bounds of the queue and the delivery timeout', () => {
            const { Producer } = require('node-rdkafka');
            sinon.stub(Producer.prototype, 'connect');
            const p = new IndexingQueuePopulator({
                config: makeConfig({ maxQueued: 700, sendBatchSize: 100, sendTimeoutMs: 3000 }),
                logger,
            });
            p.setupProducers(() => {});
            const producerConfig = p._producer.producerConfig;
            assert.strictEqual(producerConfig['queue.buffering.max.messages'], 800);
            assert.strictEqual(producerConfig['max.in.flight.requests.per.connection'], 1);
            // the topic configuration is what librdkafka applies to the messages
            assert.strictEqual(p._producer.topicConfig['message.timeout.ms'], 3000);
            assert.strictEqual(p._producer._producer.topicConfig['message.timeout.ms'], 3000);
        });

        beforeEach(() => filter(bucketEntry('docs', [TAG])));

        it('should retry a batch, then drop it and count it', async () => {
            populator = new IndexingQueuePopulator({ config: makeConfig({ sendRetries: 2 }), logger });
            send = sinon.stub().callsArgWith(1, new Error('broker down'));
            populator._producer = { send };
            await filter(bucketEntry('docs', [TAG]), objectEntry('docs', 'a.md', {}));
            assert.strictEqual(send.callCount, 3);
            assert.strictEqual(populator.getStatus().dropped, 1);
            assert.strictEqual(populator.getStatus().sent, 0);
        });

        it('should deliver after a retry when the broker comes back', async () => {
            populator = new IndexingQueuePopulator({ config: makeConfig({ sendRetries: 2 }), logger });
            send = sinon.stub();
            send.onFirstCall().callsArgWith(1, new Error('broker down'));
            send.callsArg(1);
            populator._producer = { send };
            await filter(bucketEntry('docs', [TAG]), objectEntry('docs', 'a.md', {}));
            assert.strictEqual(send.callCount, 2);
            assert.strictEqual(populator.getStatus().sent, 1);
            assert.strictEqual(populator.getStatus().dropped, 0);
        });

        it('should give up on a batch the broker never answers', async () => {
            send = sinon.stub().callsFake(() => {});
            populator._producer = { send };
            await filter(objectEntry('docs', 'a.md', {}));
            assert.strictEqual(populator.getStatus().dropped, 1);
        });

        it('should ship the entries in batches, in order', async () => {
            populator = new IndexingQueuePopulator({ config: makeConfig({ sendBatchSize: 2 }), logger });
            populator._producer = { send };
            await filter(bucketEntry('docs', [TAG]), ...[1, 2, 3, 4, 5].map(i => objectEntry('docs', `f${i}.md`, {})));
            assert.deepStrictEqual(
                send.getCalls().map(call => call.args[0].length),
                [2, 2, 1],
            );
            assert.deepStrictEqual(
                messages().map(m => m.envelope.key),
                ['f1.md', 'f2.md', 'f3.md', 'f4.md', 'f5.md'],
            );
        });

        it('should drop and count what does not fit in the queue', async () => {
            populator = new IndexingQueuePopulator({
                config: makeConfig({ maxQueued: 2, sendTimeoutMs: 1000 }),
                logger,
            });
            send = sinon.stub().callsFake(() => {});
            populator._producer = { send };
            await filter(bucketEntry('docs', [TAG]));
            // synchronous burst: the sender has not started yet
            for (let i = 0; i < 5; i++) {
                populator.filterAsync(objectEntry('docs', `f${i}.md`, {}), () => {});
            }
            assert.strictEqual(populator.getStatus().queued, 2);
            assert.strictEqual(populator.getStatus().dropped, 3);
            populator._stopped = true;
        });

        it('should log counts only when it drops', async () => {
            const warn = sinon.spy(populator.log, 'warn');
            send.callsArgWith(1, new Error('broker down'));
            await filter(objectEntry('docs', 'secret-key.md', {}));
            assert(warn.called);
            assert(!JSON.stringify(warn.args).includes('secret-key'));
        });

        it('should work when the producer does not exist yet', async () => {
            populator._producer = null;
            await filter(objectEntry('docs', 'a.md', {}));
            assert.strictEqual(populator.getStatus().dropped, 1);
            assert.strictEqual(populator.getStatus().producerReady, false);
        });

        it('should flush the queue when closed', done => {
            send = sinon.stub().callsFake((batch, cb) => setTimeout(cb, 20));
            populator._producer = { send };
            populator._producer.close = cb => cb();
            populator.filterAsync(objectEntry('docs', 'a.md', {}), () => {});
            populator.close(err => {
                assert.ifError(err);
                assert.strictEqual(populator.getStatus().sent, 1);
                assert.strictEqual(populator.getStatus().queued, 0);
                done();
            });
        });

        it('should stop at the deadline when closed with a broker that never answers', done => {
            populator = new IndexingQueuePopulator({
                config: makeConfig({ sendTimeoutMs: 5000, closeTimeoutMs: 50 }),
                logger,
            });
            send = sinon.stub().callsFake(() => {});
            populator._producer = { send, close: cb => cb() };
            populator._tagResolver.update('docs', [TAG]);
            populator.filterAsync(objectEntry('docs', 'a.md', {}), () => {});
            const start = Date.now();
            populator.close(err => {
                assert.ifError(err);
                assert(Date.now() - start < 1000);
                assert(populator.getStatus().dropped >= 1);
                done();
            });
        });
    });

    describe('isolation from the shared batch of the log reader ::', () => {
        const LogReader = require('../../../lib/queuePopulator/LogReader');
        const QueuePopulatorExtension = require('../../../lib/queuePopulator/QueuePopulatorExtension');

        // stands for replication, lifecycle or notification: publishes to its topic
        class ReplicationLike extends QueuePopulatorExtension {
            filter(entry) {
                if (entry.bucket !== '__metastore') {
                    this.publish('replication-topic', `${entry.bucket}/${entry.key}`, '{}');
                }
            }
        }

        function runBatch(indexingProducer) {
            populator._producer = indexingProducer;
            const replication = new ReplicationLike({ config: {}, logger });
            const reader = new LogReader({
                logId: 'test',
                zkClient: {},
                logConsumer: {},
                logger,
                extensions: [replication, populator],
                metricsHandler: { messages: () => {}, logTimestamp: () => {} },
            });
            const replicationSend = sinon.stub().callsArg(1);
            reader._producers['replication-topic'] = { send: replicationSend };
            reader._processReadRecords = (params, batchState, done) => done();
            reader._processPrepareEntries = (batchState, done) => {
                // eslint-disable-next-line no-param-reassign
                batchState.logRes = { info: { start: 1 }, log: {} };
                const entries = [bucketEntry('docs', [TAG])];
                for (let i = 0; i < 20; i++) {
                    entries.push(objectEntry('docs', `f${i}.md`, { 'content-md5': ETAG }));
                }
                entries.forEach(entry => {
                    batchState.currentRecords.push({
                        db: entry.bucket,
                        entries: [{ type: entry.type, key: entry.key, value: entry.value }],
                        timestamp: 't',
                    });
                });
                done();
            };
            const saveOffset = sinon.stub().yields();
            reader._processSaveLogOffset = (batchState, done) => saveOffset(batchState, done);
            return new Promise((resolve, reject) => {
                const started = Date.now();
                reader.processLogEntries({ maxRead: 100 }, err =>
                    err ? reject(err) : resolve({ replicationSend, saveOffset, took: Date.now() - started }),
                );
            });
        }

        afterEach(() => {
            populator._stopped = true;
        });

        it('should publish the other extensions entries and save the offset when indexing rejects', async () => {
            const producer = { send: sinon.stub().callsArgWith(1, new Error('not authorized')) };
            const { replicationSend, saveOffset } = await runBatch(producer);
            assert.strictEqual(replicationSend.callCount, 1);
            assert.strictEqual(replicationSend.firstCall.args[0].length, 20);
            assert.strictEqual(saveOffset.callCount, 1);
        });

        it('should publish the other extensions entries and save the offset when indexing never answers', async () => {
            const producer = { send: sinon.stub().callsFake(() => {}) };
            const { replicationSend, saveOffset, took } = await runBatch(producer);
            assert.strictEqual(replicationSend.firstCall.args[0].length, 20);
            assert.strictEqual(saveOffset.callCount, 1);
            // the batch did not wait for the 200 ms delivery timeout
            assert(took < 150, `batch took ${took} ms`);
        });

        it('should publish the other extensions entries when the tag lookup hangs', async () => {
            populator._tagResolver._lookup = () => new Promise(() => {});
            populator._tagResolver.remove('docs');
            const producer = { send: sinon.stub().callsArg(1) };
            const { replicationSend, saveOffset } = await runBatch(producer);
            assert.strictEqual(replicationSend.firstCall.args[0].length, 20);
            assert.strictEqual(saveOffset.callCount, 1);
        });
    });

    describe('read of the tags in bucketd ::', () => {
        const BucketClient = require('@scality/bucketclient').RESTClient;
        const make = () =>
            new IndexingQueuePopulator({ config, logger, bucketdConfig: { host: 'bucketd', port: 9000 } });

        afterEach(() => sinon.restore());

        it('should read the attributes of the bucket and return its tags', async () => {
            const get = sinon.stub(BucketClient.prototype, 'getBucketAttributes').callsFake((b, id, cb) => {
                cb(null, JSON.stringify({ name: b, tags: [TAG] }));
            });
            const p = make();
            assert.deepStrictEqual(await p._tagResolver._lookup('docs'), [TAG]);
            assert.strictEqual(get.firstCall.args[0], 'docs');
        });

        it('should return no tags for a bucket without tags, null for a bucket that does not exist', async () => {
            const get = sinon.stub(BucketClient.prototype, 'getBucketAttributes');
            get.onFirstCall().callsFake((b, id, cb) => cb(null, JSON.stringify({ name: b })));
            get.onSecondCall().callsFake((b, id, cb) => cb({ code: 404 }));
            const p = make();
            assert.deepStrictEqual(await p._tagResolver._lookup('docs'), []);
            assert.strictEqual(await p._tagResolver._lookup('gone'), null);
        });

        it('should fail on a bucketd error and on a body that is not JSON', async () => {
            const get = sinon.stub(BucketClient.prototype, 'getBucketAttributes');
            get.onFirstCall().callsFake((b, id, cb) => cb({ code: 500 }));
            get.onSecondCall().callsFake((b, id, cb) => cb(null, '}{'));
            const p = make();
            await assert.rejects(() => p._tagResolver._lookup('docs'));
            await assert.rejects(() => p._tagResolver._lookup('docs'));
        });

        it('should not read bucketd when the log source is not bucketd', () => {
            const p = new IndexingQueuePopulator({ config, logger });
            assert.strictEqual(p._tagResolver.canLookup(), false);
        });
    });
});
