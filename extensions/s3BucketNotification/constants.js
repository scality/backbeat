'use strict';

const { CONFIG_OVERRIDES } = require('../../lib/config/configOverrides');

module.exports = {
    extensionName: 's3BucketNotification',
    defaultTopic: 's3-bucket-notification-auto-0-0',
    envelopeVersion: 1,
    ruleStoreConcurrency: 10,
    switchSources: {
        configFile: 'config file',
        overrides: CONFIG_OVERRIDES,
    },
    metricNames: {
        eventsRead: 's3_bucket_notification_populator_events_total',
        eventsPublished: 's3_bucket_notification_populator_published_total',
    },
};
