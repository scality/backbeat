'use strict';

const joi = require('joi');

const { extensionConfigValidator } = require('../../lib/config/extensionConfigValidator');
const { extensionName, defaultTopic } = require('./constants');

// the keys only: every backbeat process loads the config, so a refusal of the
// log source here would stop the processes that do not run this extension
const joiSchema = joi.object({
    topic: joi.string().default(defaultTopic),
});

module.exports = {
    S3BucketNotificationConfigJoiSchema: joiSchema,
    S3BucketNotificationConfigValidator:
        extensionConfigValidator(extensionName, joiSchema),
};
