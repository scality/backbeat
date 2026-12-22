# indexing extension

Queue populator extension, sibling of `notification`. It reads the metadata log
like every other populator extension and, for the buckets tagged
`indexing=enabled`, writes one small JSON envelope per object change to a Kafka
topic that belongs to an indexing stack (a vector database indexer).

An envelope is a hint that a key changed. It carries no authority: the consumer
asks S3 what the object is now.

## What it emits

Envelope version 1, one message per log entry of an object in a tagged bucket:

```json
{
    "v": 1,
    "source": "oplog",
    "bucket": "docs-public",
    "key": "guides/install.md",
    "hint": "changed",
    "version_id": "<encoded version id, or \"null\">",
    "etag": "d41d8cd98f00b204e9800998ecf8427e",
    "event_time": "2026-12-10T01:00:00.000Z",
    "emitted_at": "2026-12-10T01:00:00.120Z"
}
```

- `hint` is `deleted` for a delete (log entry type `del` of the raft log or
  `delete` of the MongoDB and Kafka log sources), a delete marker or an
  `s3:ObjectRemoved:*` operation, `changed` otherwise (put, overwrite,
  metadata-only update).
- `version_id` is absent for a non-versioned object and `"null"` for a null
  version. `etag` is absent when the entry has none (delete markers, deletes).
- `event_time` is the time the store gives (oplog timestamp, else the
  `last-modified` of the object). A delete of the raft log has none: the
  emission time stands in.
- `version_id` also comes from the key for a delete of one version.
- Kafka key: the raw `<bucket>/<key>` (not URL-encoded, unlike the notification
  extension), the same for every version of an object. Headers: `traceparent`
  and `tracestate` when the log entry has them, and `s3index-source: oplog`.
- A versioned write logs a master and a version entry: only the version entry
  is emitted. The other entries are emitted as they come, so a consumer can see
  the same change twice (for example a delete of a version and the update of the
  master after it): it must treat the hints as idempotent.

## Configuration

```json
"extensions": {
    "indexing": {
        "kafka": { "hosts": "kafka.indexing:9092", "producerParams": {} },
        "topic": "s3index.changes",
        "tag": { "key": "indexing", "value": "enabled" }
    }
}
```

`kafka.hosts` is the Kafka of the indexing stack, not the Kafka of backbeat. The
extension has a producer of its own, with the Java-compatible partitioner
(`murmur2_random`), so that all messages for one object reach one partition
whichever producer of the stack writes them. The topic name is used as
configured: `KAFKA_TOPIC_PREFIX` does not apply. The extension needs no
ZooKeeper, and the populator starts whether the indexing Kafka is up or not. The
queue populator still requires `queuePopulator.probeServer` when `notification`
is not configured too.

Other settings (defaults): `tagCacheTtlMs` 60000, `maxQueued` 5000,
`sendBatchSize` 500, `maxHeld` 5000, `sendTimeoutMs` 5000, `sendRetries` 3,
`sendRetryDelayMs` 200 (doubled each retry), `pollIntervalMs` 100 (delivery
reports), `closeTimeoutMs` 5000, `lookupTimeoutMs` 5000, `maxCachedBuckets` 10000.

## Delivery

The extension can never fail or delay the batch the log reader shares with
replication, lifecycle and notification. `filterAsync` does only cheap
synchronous work and puts the message in a bounded in-memory queue; a background
sender ships it in batches (one `send` per batch, a timeout, a bounded number of
retries, order kept, so the messages of one key stay in log order). When the
queue is full, when the holding list is full (see "How the tags are known"),
when a batch still fails after its retries, or while the producer is not ready
(not connected yet, or the cluster lost), the messages are dropped and counted,
with a reason, and the populator carries on. A failed batch logs one error line
with its count, never one per message; a producer that is not ready is not
called and logs no error line, only the warning below.

Delivery is therefore best effort with bounded loss, which is acceptable by
design: a hint carries no authority, and the audit of the bucket lister repairs
the gaps. The populator's offset advances whether or not the hints were
delivered. A message may also be sent twice (a retry after a timeout).

- Counters (Prometheus, on the populator's metrics route):
  `s3_indexing_messages_total{status="sent|dropped"}` and
  `s3_indexing_messages_dropped_total{reason="queue_full|holding_full|lookup_failed|producer_not_ready|send_failed|closed"}`,
  `s3_indexing_bucket_lookup_failures_total` and
  `s3_indexing_tag_refresh_failures_total`. Drops are also logged as a warning
  at most once a minute, with counts only, never keys.
- The status output (verbose liveness log of the populator) has an
  `extension-IndexingQueuePopulator` field: `producerReady`, `queued`, `sent`,
  `held`, `dropped`, `droppedByReason`, `bucketLookupFailures`,
  `tagRefreshFailures`. It is information only: the populator
  stays healthy when only the indexing Kafka is down.
- On close the queue gets `closeTimeoutMs` to empty; what is left in the queue
  or in flight is counted as dropped (`closed`). Events still held for a tag
  read are not counted: nobody knows yet that their bucket is indexed.
- The producer does not ask the cluster for the `backbeat-sanitycheck` topic.

## Producer isolation

The producer of this extension is not the producer of the log reader. It does
not feed Backbeat's own Kafka backlog metrics with the indexing cluster's
delivery reports or statistics (`statistics.interval.ms` is 0), and it never
logs its configuration: `kafka.producerParams` (SASL, key passwords) appear in
no log line. `lib/BackbeatProducer.js` (`onEventError`) still logs the whole
configuration for the other producers of Backbeat; this producer overrides it.
Its own queue is bounded to `maxQueued + sendBatchSize` messages
(`queue.buffering.max.messages`), librdkafka gives up on a message after
`sendTimeoutMs` (`message.timeout.ms`, a topic-level setting, so it is set in
the topic configuration of the producer), and one request at a time goes to a
broker (`max.in.flight.requests.per.connection` 1), so that a retry cannot
reorder the messages of a key.

## How the tags are known

The tags are in the attributes of the bucket entries of the log. A bucket's tags
show up there only when its attributes change after the reader started. The
extension therefore keeps the tag state per bucket in memory (bounded,
`maxCachedBuckets`), fed by the bucket entries, and, for a bucket it has not
seen in the log, reads the attributes once from bucketd (`getBucketAttributes`)
the first time one of its objects appears. A bucket entry that arrives while
that read runs wins over it. An answer is refreshed after `tagCacheTtlMs` (60 s
by default): the tag of a bucket changed on a raft session or a shard that
another populator reads is noticed within that time, by reading the attributes
again, in the background. Meanwhile the last known answer is used, so a busy
bucket is never held up by its refresh. If a refresh fails or times out, the
last answer is kept (a hint published on an old yes is harmless, a lost event is
not), the failure is counted and the next try waits 1 s, doubling up to 60 s. A
change seen in the log of this populator applies at once. With a log source
other than bucketd there is no such read, so the answer is kept for as long as
the bucket stays cached (`maxCachedBuckets`).

The first read never blocks the batch, and never delays another bucket: the
events of a bucket whose tags are being read wait, in order, in a holding list
of their own (`maxHeld`), apart from the send queue, and move to it once the
answer says the bucket is indexed. Beyond `maxHeld` they are dropped and counted
(`holding_full`). If the first read fails or times out (`lookupTimeoutMs`), the
held events are dropped and counted (`lookup_failed`), the answer is not cached
(the next entry tries again) and the failure is counted.

The skip of bucket names containing `..` and of keys starting with the multipart
prefix is the same test as in the notification extension
(`NotificationQueuePopulator`), and shared with it, including its edge cases (a
key `mpuShadowBucket-notes.txt` in a normal bucket is skipped too).

## What it does not do

- Objects that existed before the extension ran, or before a bucket was tagged,
  produce no message: the log holds only changes. A lister (backfill, then
  periodic audit) has to cover them.
- When the log source is not bucketd (MongoDB oplog, Kafka log), there is no
  read of the bucket attributes: a bucket tagged before the reader started is
  not seen until its tags change. Fail closed: it is treated as not indexed.
- It does not guarantee delivery. See "Delivery" below.
- It cannot tell a write that changes no content from one that does. Backbeat's
  own status writes (replication status, lifecycle) are log entries of the same
  kind as a user's metadata update: they carry no `originOp` of their own
  (nothing in this repository sets it; CloudServer sets it for its S3
  operations), and one entry holds no previous value to compare with. They
  produce a `changed` hint; a consumer that compares the ETag and the version it
  already indexed absorbs them. If a mark of origin is added to those writes,
  the extension can skip them.
- It does not read, parse or fetch object data, and does not check the
  versioning state of the bucket.
