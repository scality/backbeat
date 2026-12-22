'use strict';

const assert = require('assert');

describe('createDeliveryParts', () => {
    let createDeliveryParts;

    // loaded here, so that a missing module fails these tests and no other
    before(() => {
        ({ createDeliveryParts } = require('../../../../extensions/s3BucketNotification/deliveryWorker/deliveryParts'));
    });

    it('should throw until a Kafka client exists', () => {
        assert.throws(() => createDeliveryParts({ config: {}, log: {} }), /no Kafka client/);
    });
});
