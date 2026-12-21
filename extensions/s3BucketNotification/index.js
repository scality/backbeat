const { S3BucketNotificationConfigValidator } =
    require('./S3BucketNotificationConfigValidator');
const { extensionName } = require('./constants');

module.exports = {
    name: extensionName,
    version: '1.0.0',
    configValidator: S3BucketNotificationConfigValidator,
    // load the class only when a populator asks, so other processes do not load it or its metrics
    queuePopulatorExtension: () => require('./S3BucketNotificationQueuePopulator'),
};
