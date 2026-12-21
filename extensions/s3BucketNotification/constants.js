'use strict';

module.exports = {
    extensionName: 's3BucketNotification',
    defaultTopic: 's3-bucket-notification-auto-0-0',
    envelopeVersion: 1,
    metricNames: {
        eventsRead: 's3_bucket_notification_populator_events_total',
        eventsPublished: 's3_bucket_notification_populator_published_total',
    },
};
