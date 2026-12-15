'use strict';

const assert = require('assert');
const sinon = require('sinon');
const { ZenkoMetrics } = require('@scality/arsenal').metrics;

const eventsRead = 's3_bucket_notification_populator_events_total';
const eventsPublished = 's3_bucket_notification_populator_published_total';

describe('S3BucketNotificationMetrics', () => {
    let Metrics;

    // loaded here, so that a load failure fails only the tests that need it
    before(() => {
        Metrics = require('../../../extensions/s3BucketNotification/S3BucketNotificationMetrics')
            .S3BucketNotificationMetrics;
    });

    afterEach(() => {
        sinon.restore();
    });

    // the registry is shared, so each test compares a value with its own start
    const valueOf = async name => (await ZenkoMetrics.getMetric(name).get()).values[0].value;

    it('should count an event read', async () => {
        const [readBefore, publishedBefore] = [await valueOf(eventsRead), await valueOf(eventsPublished)];
        Metrics.onEventRead({ error: sinon.spy() });
        assert.strictEqual(await valueOf(eventsRead), readBefore + 1);
        assert.strictEqual(await valueOf(eventsPublished), publishedBefore);
    });

    it('should count a published event', async () => {
        const [readBefore, publishedBefore] = [await valueOf(eventsRead), await valueOf(eventsPublished)];
        Metrics.onEventPublished({ error: sinon.spy() });
        assert.strictEqual(await valueOf(eventsPublished), publishedBefore + 1);
        assert.strictEqual(await valueOf(eventsRead), readBefore);
    });

    it('should log a failed update and go on', () => {
        const log = { error: sinon.spy() };
        sinon.stub(ZenkoMetrics.getMetric(eventsRead), 'inc').throws(new Error('failed'));
        assert.doesNotThrow(() => Metrics.onEventRead(log));
        sinon.assert.calledOnce(log.error);
    });

    it('should log a failed update of the published counter and go on', () => {
        const log = { error: sinon.spy() };
        sinon.stub(ZenkoMetrics.getMetric(eventsPublished), 'inc').throws(new Error('failed'));
        assert.doesNotThrow(() => Metrics.onEventPublished(log));
        sinon.assert.calledOnce(log.error);
    });

    it('should go on when a failed update has no logger', () => {
        sinon.stub(ZenkoMetrics.getMetric(eventsRead), 'inc').throws(new Error('failed'));
        sinon.stub(ZenkoMetrics.getMetric(eventsPublished), 'inc').throws(new Error('failed'));
        assert.doesNotThrow(() => Metrics.onEventRead());
        assert.doesNotThrow(() => Metrics.onEventPublished());
    });
});
