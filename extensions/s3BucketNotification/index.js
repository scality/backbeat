const { S3BucketNotificationConfigValidator } =
    require('./S3BucketNotificationConfigValidator');
const { extensionName } = require('./constants');

module.exports = {
    name: extensionName,
    version: '1.0.0',
    configValidator: S3BucketNotificationConfigValidator,
};
