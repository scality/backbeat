const assert = require('assert');
const sinon = require('sinon');
const werelogs = require('werelogs');
const { BSON } = require('mongodb');
const logger = new werelogs.Logger('ListRecordStream');
const ListRecordStream = require('../../../../../lib/queuePopulator/KafkaLogConsumer/ListRecordStream');
const KafkaLogConsumerMetrics = require('../../../../../lib/queuePopulator/KafkaLogConsumer/KafkaLogConsumerMetrics');
const bsonOplogEvents = require('../../../../utils/bsonOplogEvents');

const changeStreamDocument = {
    ns: {
        db: 'metadata',
        coll: 'example-bucket',
    },
    documentKey: {
        _id: 'example-key',
    },
    operationType: 'insert',
    clusterTime: {
        $timestamp: {
            t: 1701270357,
            i: 1,
        },
    },
    fullDocument: {
        value: {
            field: 'value',
        },
    },
};
const changeStreamDocumentUpdate = {
    ns: {
        db: 'metadata',
        coll: 'example-bucket',
    },
    documentKey: {
        _id: 'example-key',
    },
    operationType: 'update',
    clusterTime: {
        $timestamp: {
            t: 1701270357,
            i: 1,
        },
    },
    updateDescription: {
        updatedFields: {
            value: {
                field: 'value',
            },
        },
    },
    fullDocument: null,
};

const getKafkaMessage = value => ({
    value: Buffer.from(value),
    timestamp: Date.now(),
    size: 2,
    topic: 'oplog-topic',
    offset: 1337,
    partition: 0,
    key: Buffer.from('key'),
});

const getBsonKafkaMessage = doc => ({
    ...getKafkaMessage(''),
    value: Buffer.from(
        BSON.serialize({
            ...doc,
            clusterTime: new BSON.Timestamp(doc.clusterTime.$timestamp),
        }),
    ),
});

const expectedEntry = timestamp => ({
    timestamp: new Date(timestamp),
    db: 'example-bucket',
    entries: [
        {
            key: 'example-key',
            type: 'put',
            value: JSON.stringify({
                field: 'value',
            }),
            timestamp: '2023-11-29T15:05:57.000Z',
        },
    ],
});

describe('ListRecordStream', () => {
    let listRecordStream;
    beforeEach(() => {
        listRecordStream = new ListRecordStream(logger);
    });

    describe('_getType', () => {
        [
            {
                opType: 'insert',
                md: {},
                expected: 'put',
            },
            {
                opType: 'update',
                md: {
                    deleted: false,
                },
                expected: 'put',
            },
            {
                opType: 'update',
                md: {
                    deleted: true,
                },
                expected: 'delete',
            },
            {
                opType: 'replace',
                md: {},
                expected: 'put',
            },
            {
                opType: 'delete',
                md: undefined,
                expected: 'delete',
            },
            {
                opType: 'unsupported',
                md: undefined,
                expected: undefined,
            },
        ].forEach(params => {
            const { opType, md, expected } = params;
            it(`Should return correct operation type (${opType})`, done => {
                const type = listRecordStream._getType(opType, md);
                assert.strictEqual(type, expected);
                return done();
            });
        });
    });

    describe('_transform', () => {
        it('should return correct format entry', done => {
            const kafkaMessage = getKafkaMessage(JSON.stringify(changeStreamDocument));
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', data => {
                assert.deepEqual(data, {
                    timestamp: new Date(kafkaMessage.timestamp),
                    db: 'example-bucket',
                    entries: [
                        {
                            key: 'example-key',
                            type: 'put',
                            value: JSON.stringify({
                                field: 'value',
                            }),
                            timestamp: '2023-11-29T15:05:57.000Z',
                        },
                    ],
                });
                return done();
            });
        });

        it('should skip record if format is invalid', done => {
            const kafkaMessage = getKafkaMessage(JSON.stringify(changeStreamDocument));
            const InvalidKafkaMessage = getKafkaMessage('}{');
            listRecordStream.write(InvalidKafkaMessage);
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', data => {
                // Streams guarantee that data is kept in the
                // same order when writing and reading it.
                // This means that if the function doesn't work
                // as intended and processed the invalid
                // event it should be read in first by this event
                // handler which'll fail the test
                assert.deepEqual(data, {
                    timestamp: new Date(kafkaMessage.timestamp),
                    db: 'example-bucket',
                    entries: [
                        {
                            key: 'example-key',
                            type: 'put',
                            value: JSON.stringify({
                                field: 'value',
                            }),
                            timestamp: '2023-11-29T15:05:57.000Z',
                        },
                    ],
                });
                return done();
            });
        });

        it('should call onMissingKey when key is absent on a processed event', done => {
            // changeStreamDocument has no top-level 'key' field — emulates an
            // event that slipped past the $addFields stage. Should still be
            // processed (objectMd is present) but the metric helper should fire.
            const stub = sinon.stub(KafkaLogConsumerMetrics, 'onMissingKey');
            const kafkaMessage = getKafkaMessage(JSON.stringify(changeStreamDocument));
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', () => {
                assert(stub.calledOnceWith(logger, 'insert'));
                stub.restore();
                return done();
            });
        });

        it('should NOT call onMissingKey when key is present', done => {
            const stub = sinon.stub(KafkaLogConsumerMetrics, 'onMissingKey');
            const doc = { ...changeStreamDocument, key: 'example-key' };
            const kafkaMessage = getKafkaMessage(JSON.stringify(doc));
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', () => {
                assert(stub.notCalled);
                stub.restore();
                return done();
            });
        });

        it('should return correct format entry from a BSON message', done => {
            const kafkaMessage = getBsonKafkaMessage(changeStreamDocument);
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', data => {
                assert.deepEqual(data, expectedEntry(kafkaMessage.timestamp));
                return done();
            });
        });

        it('should return the update metadata from a BSON message', done => {
            const kafkaMessage = getBsonKafkaMessage(changeStreamDocumentUpdate);
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', data => {
                assert.deepEqual(data, expectedEntry(kafkaMessage.timestamp));
                return done();
            });
        });

        it('should serialize the dates of a BSON message as ISO strings', done => {
            const restoreRequestedAt = new Date('2026-12-18T10:00:00.000Z');
            const doc = {
                ...changeStreamDocument,
                fullDocument: { value: { field: 'value', archive: { restoreRequestedAt } } },
            };
            listRecordStream.write(getBsonKafkaMessage(doc));
            listRecordStream.once('data', data => {
                assert.deepStrictEqual(JSON.parse(data.entries[0].value), {
                    field: 'value',
                    archive: { restoreRequestedAt: '2026-12-18T10:00:00.000Z' },
                });
                return done();
            });
        });

        it('should skip the deleted flag update of a BSON message', done => {
            const flag = {
                ...changeStreamDocumentUpdate,
                updateDescription: { updatedFields: { 'value.deleted': true, 'value': {} }, removedFields: [] },
            };
            const kafkaMessage = getBsonKafkaMessage(changeStreamDocument);
            listRecordStream.write(getBsonKafkaMessage(flag));
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', data => {
                assert.deepEqual(data, expectedEntry(kafkaMessage.timestamp));
                return done();
            });
        });

        [
            { it: 'a corrupted BSON message', value: Buffer.from([5, 0, 0, 1, 0]) },
            { it: 'a truncated BSON message', value: Buffer.from(BSON.serialize(changeStreamDocument)).subarray(1) },
            { it: 'a message without value', value: null },
        ].forEach(params => {
            it(`should skip ${params.it}`, done => {
                const kafkaMessage = getKafkaMessage(JSON.stringify(changeStreamDocument));
                listRecordStream.write({ ...kafkaMessage, value: params.value });
                listRecordStream.write(kafkaMessage);
                listRecordStream.once('data', data => {
                    assert.deepEqual(data, expectedEntry(kafkaMessage.timestamp));
                    return done();
                });
            });
        });

        it('should decode an insert emitted by the connector as BSON', done => {
            listRecordStream.write({ ...getKafkaMessage(''), value: bsonOplogEvents.putEvent });
            listRecordStream.once('data', data => {
                assert.strictEqual(data.db, 'e2e-repl-1');
                const [entry] = data.entries;
                assert.strictEqual(entry.key, '\x7fVbb964/bson/obj-5\x0098202392959986999999RG00001e9zjrq?1');
                assert.strictEqual(entry.type, 'put');
                assert.strictEqual(entry.timestamp, '2026-12-18T15:17:20.000Z');
                assert.strictEqual(JSON.parse(entry.value).key, 'bb964/bson/obj-5');
                return done();
            });
        });

        it('should decode a restore request emitted by the connector as BSON', done => {
            listRecordStream.write({ ...getKafkaMessage(''), value: bsonOplogEvents.restoreEvent });
            listRecordStream.once('data', data => {
                assert.strictEqual(data.db, 'archive');
                const [entry] = data.entries;
                assert.strictEqual(entry.type, 'put');
                assert.deepStrictEqual(JSON.parse(entry.value).archive, {
                    archiveInfo: { archiveId: '69b2d875fc289c00d659a94b' },
                    restoreRequestedAt: '2026-12-18T15:17:26.300Z',
                    restoreRequestedDays: 1,
                });
                return done();
            });
        });

        it('should skip empty record', done => {
            const kafkaMessage = getKafkaMessage(JSON.stringify(changeStreamDocument));
            const EmptyKafkaMessage = getKafkaMessage('{}');
            listRecordStream.write(EmptyKafkaMessage);
            listRecordStream.write(kafkaMessage);
            listRecordStream.once('data', data => {
                // Streams guarantee that data is kept in the
                // same order when writing and reading it.
                // This means that if the function doesn't work
                // as intended and processed the invalid
                // event it should be read in first by this event
                // handler which'll fail the test
                assert.deepEqual(data, {
                    timestamp: new Date(kafkaMessage.timestamp),
                    db: 'example-bucket',
                    entries: [
                        {
                            key: 'example-key',
                            type: 'put',
                            value: JSON.stringify({
                                field: 'value',
                            }),
                            timestamp: '2023-11-29T15:05:57.000Z',
                        },
                    ],
                });
                return done();
            });
        });
    });

    describe('_isDeletedFlagUpdate', () => {
        const flagUpdate = (updatedFields, removedFields = []) => ({
            ...changeStreamDocumentUpdate,
            updateDescription: { updatedFields, removedFields, truncatedArrays: [] },
        });
        [
            { it: 'the deleted flag update', doc: flagUpdate({ 'value.deleted': true }), expected: true },
            {
                it: 'the deleted flag update with the empty value of location stripping',
                doc: flagUpdate({ 'value.deleted': true, 'value': {} }),
                expected: true,
            },
            { it: 'the flag reset to false', doc: flagUpdate({ 'value.deleted': false }), expected: false },
            {
                it: 'the placeholder update',
                doc: flagUpdate({ 'value.isPHD': true, 'value.versionId': 'vid', 'value.deleted': false, 'value': {} }),
                expected: false,
            },
            {
                it: 'the flag set along another field',
                doc: flagUpdate({ 'value.deleted': true, 'value.isPHD': true }),
                expected: false,
            },
            {
                it: 'the flag set along a non-empty value',
                doc: flagUpdate({ 'value.deleted': true, 'value': { key: 'obj' } }),
                expected: false,
            },
            {
                it: 'the flag set along removed fields',
                doc: flagUpdate({ 'value.deleted': true }, ['value.isPHD']),
                expected: false,
            },
            {
                it: 'the update carrying the deleted metadata',
                doc: flagUpdate({ value: { key: 'obj', deleted: true } }),
                expected: false,
            },
            {
                it: 'an insert',
                doc: { ...changeStreamDocument, updateDescription: { updatedFields: { 'value.deleted': true } } },
                expected: false,
            },
        ].forEach(params => {
            it(`should return ${params.expected} for ${params.it}`, () => {
                assert.strictEqual(listRecordStream._isDeletedFlagUpdate(params.doc), params.expected);
            });
        });

        it('should skip the deleted flag update', done => {
            const flag = flagUpdate({ 'value.deleted': true, 'value': {} });
            listRecordStream.write(getKafkaMessage(JSON.stringify(flag)));
            listRecordStream.write(getKafkaMessage(JSON.stringify(changeStreamDocument)));
            listRecordStream.once('data', data => {
                assert.strictEqual(data.entries[0].type, 'put');
                assert.strictEqual(data.entries[0].value, JSON.stringify({ field: 'value' }));
                return done();
            });
        });
    });

    describe('_getTimestamp', () => {
        [
            { it: 'extended JSON', timestamp: { $timestamp: { t: 1701270357, i: 1 } } },
            { it: 'BSON', timestamp: new BSON.Timestamp({ t: 1701270357, i: 1 }) },
        ].forEach(params => {
            it(`should return the date of a ${params.it} timestamp`, () => {
                assert.strictEqual(listRecordStream._getTimestamp(params.timestamp), '2023-11-29T15:05:57.000Z');
            });
        });
    });

    describe('_getObjectMd', () => {
        [
            {
                it: 'insert',
                doc: changeStreamDocument,
                exp: changeStreamDocument.fullDocument.value,
            },
            {
                it: 'update',
                doc: changeStreamDocumentUpdate,
                exp: changeStreamDocumentUpdate.updateDescription.updatedFields.value,
            },
        ].forEach(params => {
            it(`Should return correct object metadata (${params.it})`, () => {
                const md = listRecordStream._getObjectMd(params.doc);
                assert.deepEqual(md, params.exp);
            });
        });
    });
});
