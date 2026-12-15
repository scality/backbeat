'use strict';

module.exports = {
    extensionName: 's3BucketNotification',
    defaultTopic: 's3-bucket-notification-auto-0-0',
    envelopeVersion: 1,
    // 'none' is in the list because a process that runs no queue populator,
    // such as the worker, can hold the block
    acceptedLogSources: ['bucketd', 'dmd', 'none'],
    // the configOverrides module does not export the name of its variable
    switchSources: {
        configFile: 'config file',
        overrides: 'BACKBEAT_CONFIG_OVERRIDES',
    },
    metricNames: {
        eventsRead: 's3_bucket_notification_populator_events_total',
        eventsPublished: 's3_bucket_notification_populator_published_total',
    },
};
