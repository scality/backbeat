'use strict';

const { ZenkoMetrics } = require('@scality/arsenal').metrics;

const { metricNames } = require('./constants');

// The counters have no label: an account or a destination label has no bound.
const eventsRead = ZenkoMetrics.createCounter({
    name: metricNames.eventsRead,
    help: 'Total number of log entries that the tenant bucket notification populator read',
});

const eventsPublished = ZenkoMetrics.createCounter({
    name: metricNames.eventsPublished,
    help: 'Total number of events that the tenant bucket notification populator published',
});

class S3BucketNotificationMetrics {
    static handleError(log, err, method) {
        if (log) {
            log.error('failed to update prometheus metrics', { error: err, method });
        }
    }

    static onEventRead(log) {
        try {
            eventsRead.inc();
        } catch (err) {
            S3BucketNotificationMetrics.handleError(log, err, 'S3BucketNotificationMetrics.onEventRead');
        }
    }

    static onEventPublished(log) {
        try {
            eventsPublished.inc();
        } catch (err) {
            S3BucketNotificationMetrics.handleError(log, err, 'S3BucketNotificationMetrics.onEventPublished');
        }
    }
}

module.exports = {
    S3BucketNotificationMetrics,
};
