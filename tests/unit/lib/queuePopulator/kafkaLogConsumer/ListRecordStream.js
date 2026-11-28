const assert = require('assert');
const sinon = require('sinon');
const werelogs = require('werelogs');
const logger = new werelogs.Logger('ListRecordStream');
const ListRecordStream = require('../../../../../lib/queuePopulator/KafkaLogConsumer/ListRecordStream');
const KafkaLogConsumerMetrics = require('../../../../../lib/queuePopulator/KafkaLogConsumer/KafkaLogConsumerMetrics');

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
