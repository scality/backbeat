const assert = require('assert');
const sinon = require('sinon');
const stream = require('stream');
const util = require('util');

const ZookeeperMock = require('zookeeper-mock');
const { Logger } = require('werelogs');

const RaftLogReader = require('../../../../lib/queuePopulator/RaftLogReader');

const TOPIC = 'raft-log-reader-test-topic';
const FIRST_SEQ = 7;

class FakeRecordStream extends stream.PassThrough {
    constructor() {
        super({ objectMode: true });
    }
}

// Serves the records from the sequence it is asked for, like a raft
// session: the first record of the batch has sequence `info.start`.
class FakeLogConsumer {
    constructor(records, params = {}) {
        this.records = records;
        this.withInfo = params.withInfo !== false;
    }

    readRecords(params, cb) {
        const startSeq = Number(params.startSeq);
        const log = new FakeRecordStream();
        this.records.slice(startSeq - FIRST_SEQ).forEach(record => log.write(record));
        log.end();
        const res = { log };
        if (this.withInfo) {
            res.info = {
                start: startSeq,
                end: FIRST_SEQ + this.records.length - 1,
                cseq: FIRST_SEQ + this.records.length - 1,
            };
        }
        process.nextTick(cb, null, res);
    }
}

function makeRecord(keys, method) {
    return {
        db: 'bucket',
        method,
        timestamp: '2026-12-21T00:00:00.000Z',
        entries: keys.map(key => ({ type: 'put', key, value: '{}' })),
    };
}

function makeExtension(filter) {
    return {
        needsLogPosition: true,
        setBatch(batch) { this.batch = batch; },
        unsetBatch() { this.batch = null; },
        filter: filter || sinon.spy(),
    };
}

describe('RaftLogReader', () => {
    let zkClient;
    let metricsHandler;

    function makeReader(records, extensions, params) {
        const reader = new RaftLogReader({
            zkClient,
            kafkaConfig: { hosts: 'localhost:9092' },
            bucketdConfig: { host: '127.0.0.1', port: 9000 },
            raftId: 1,
            logger: new Logger('test:RaftLogReader'),
            extensions,
            extensionNames: ['test'],
            metricsHandler,
        });
        reader.setLogConsumer(new FakeLogConsumer(records, params));
        return reader;
    }

    // stores the offset the reader starts from, as a previous run left it
    async function setupReader(reader, savedOffset) {
        await util.promisify(zkClient.mkdirp.bind(zkClient))(reader.pathToLogOffset);
        await util.promisify(zkClient.setData.bind(zkClient))(
            reader.pathToLogOffset, Buffer.from(String(savedOffset)), -1);
        await util.promisify(reader.setup.bind(reader))();
    }

    const processBatch = reader => util.promisify(reader.processLogEntries.bind(reader))({ maxRead: 100 });

    beforeEach(() => {
        sinon.restore();
        zkClient = new ZookeeperMock().createClient('localhost:2181');
        metricsHandler = {
            logReadOffset: sinon.stub(),
            logSize: sinon.stub(),
            logTimestamp: sinon.stub(),
            messages: sinon.stub(),
        };
    });

    afterEach(() => {
        sinon.restore();
    });

    describe('getRecordLogPosition', () => {
        let reader;

        beforeEach(() => {
            reader = makeReader([], []);
        });

        [
            ['no logRes', undefined, 0],
            ['no info', { log: new FakeRecordStream() }, 0],
            ['start null', { log: new FakeRecordStream(), info: { start: null } }, 0],
            ['start a string', { log: new FakeRecordStream(), info: { start: '7' } }, 0],
            ['start above the largest safe integer',
                { log: new FakeRecordStream(), info: { start: Number.MAX_SAFE_INTEGER + 2 } }, 0],
            ['a sum that is not a safe integer',
                { log: new FakeRecordStream(), info: { start: Number.MAX_SAFE_INTEGER } }, 1],
            ['a negative start', { log: new FakeRecordStream(), info: { start: -1 } }, 0],
            ['start NaN', { log: new FakeRecordStream(), info: { start: NaN } }, 0],
            ['start Infinity', { log: new FakeRecordStream(), info: { start: Infinity } }, 0],
            ['a negative record index', { log: new FakeRecordStream(), info: { start: 7 } }, -1],
            ['a record index that is not an integer',
                { log: new FakeRecordStream(), info: { start: 7 } }, 0.5],
            ['a stream with getOffset', (() => {
                const log = new FakeRecordStream();
                log.getOffset = () => 5;
                return { log, info: { start: 7 } };
            })(), 0],
        ].forEach(([description, logRes, recordIndex]) => {
            it(`should give no offset when the batch gives no usable start (${description})`, () => {
                assert.strictEqual(reader.getRecordLogPosition(logRes, recordIndex), undefined);
            });
        });
    });

    it('should fail the batch when a record has no usable start', async () => {
        const extension = makeExtension();
        const reader = makeReader([makeRecord(['k1'])], [extension], { withInfo: false });
        await setupReader(reader, FIRST_SEQ);

        await assert.rejects(processBatch(reader), err => err.is.InternalError === true);
        assert.strictEqual(extension.filter.callCount, 0);
        assert.strictEqual(reader.logOffset, '7');
    });

    [
        ['not given', undefined],
        ['negative', -1],
    ].forEach(([description, entryIndex]) => {
        it(`should fail when the entry index is ${description}`, done => {
            const extension = makeExtension();
            const reader = makeReader([], [extension]);
            const batchState = { logRes: { log: new FakeRecordStream(), info: { start: 7 } } };
            reader._processLogEntry(batchState, makeRecord([]), { type: 'put', key: 'k1', value: '{}' }, err => {
                assert(err);
                assert.strictEqual(err.is.InternalError, true);
                assert.strictEqual(extension.filter.callCount, 0);
                done();
            }, 0, entryIndex);
        });
    });

    it('should give the same positions when the reader starts again from a saved offset', async () => {
        const records = [
            makeRecord(['k7']),
            makeRecord(['k8'], 10),
            makeRecord(['k9a', 'k9b']),
        ];
        const seen = [];
        const asking = makeExtension(entry => seen.push([entry.key, entry.logPosition]));
        const first = makeReader(records, [asking]);
        await setupReader(first, FIRST_SEQ);
        await processBatch(first);

        assert.deepStrictEqual(seen, [
            ['k7', { offset: 7, entryIndex: 0 }],
            ['k9a', { offset: 9, entryIndex: 0 }],
            ['k9b', { offset: 9, entryIndex: 1 }],
        ]);
        assert.strictEqual(first.logOffset, 10);

        seen.length = 0;
        // the stored offset of the first run is gone with its client
        zkClient = new ZookeeperMock().createClient('localhost:2181');
        const second = makeReader(records, [asking]);
        await setupReader(second, 9);
        await processBatch(second);
        assert.deepStrictEqual(seen, [
            ['k9a', { offset: 9, entryIndex: 0 }],
            ['k9b', { offset: 9, entryIndex: 1 }],
        ]);
    });

    it('should keep the saved offset when a publish fails', async () => {
        const extension = makeExtension(function filter() {
            this.batch[TOPIC] = [{ key: 'k1', message: '{}' }];
        });
        const reader = makeReader([makeRecord(['k1'])], [extension]);
        reader._producers[TOPIC] = { send: (entries, cb) => cb(new Error('publish failed')) };
        await setupReader(reader, FIRST_SEQ);

        await assert.rejects(processBatch(reader), /publish failed/);
        assert.strictEqual(reader.logOffset, '7');
    });
});
