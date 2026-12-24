'use strict';

const assert = require('assert');

const ActionQueueEntry = require('../../../lib/models/ActionQueueEntry');

const GarbageCollectorProducer = require('../../../extensions/gc/GarbageCollectorProducer');

class KafkaProducerMock {
    constructor() {
        this._messageExpected = null;
    }

    setExpectedMessage(message) {
        this._expectedMessage = message;
    }

    hasProcessedExpectedMessage() {
        return this._expectedMessage === null;
    }

    send(messages, cb) {
        if (this._expectedMessage) {
            assert.strictEqual(messages.length, 1);
            assert.deepStrictEqual(this._expectedMessage, JSON.parse(messages[0].message));
            this._expectedMessage = null;
        }
        return process.nextTick(() =>
            cb(
                null,
                messages.map(() => ({
                    topic: 'gc-topic',
                    partition: 1,
                    offset: 2,
                })),
            ),
        );
    }
}

describe('garbage collector producer close', () => {
    it('flushes and closes the producer', async () => {
        const gcProducer = new GarbageCollectorProducer();
        let closed = false;
        gcProducer._producer = {
            close: cb => {
                closed = true;
                process.nextTick(cb);
            },
        };

        await gcProducer.close();
        assert.ok(closed);
    });

    it('does nothing when the producer is not set up', async () => {
        await new GarbageCollectorProducer().close();
    });
});

describe('garbage collector producer', () => {
    let gcProducer;
    const kafkaProducerMock = new KafkaProducerMock();

    before(() => {
        gcProducer = new GarbageCollectorProducer();
        gcProducer._producer = kafkaProducerMock;
    });
    [
        {
            testDesc: 'with no dataStoreVersionId',
            dataLocations: [
                {
                    key: 'foo',
                    dataStoreName: 'ds',
                    size: 10,
                },
            ],
        },
        {
            testDesc: 'with a dataStoreVersionId',
            dataLocations: [
                {
                    key: 'foo',
                    dataStoreName: 'ds',
                    size: 10,
                    dataStoreVersionId: 'someversion',
                },
            ],
        },
    ].forEach(testSpec => {
        it(`should send a valid GC message to kafka ${testSpec.testDesc}`, done => {
            const action = ActionQueueEntry.create('deleteData').setAttribute(
                'target.locations',
                testSpec.dataLocations,
            );
            kafkaProducerMock.setExpectedMessage({
                action: 'deleteData',
                actionId: action.getActionId(),
                target: {
                    locations: testSpec.dataLocations,
                },
            });
            gcProducer.publishActionEntry(action);
            assert(kafkaProducerMock.hasProcessedExpectedMessage());
            done();
        });
    });
});
