'use strict';

const joi = require('joi');

const { extensionConfigValidator } = require('../../lib/config/extensionConfigValidator');
const { extensionName, defaultTopic, acceptedLogSources } = require('./constants');

// the keys only: a class that validates its params with this schema and no
// context does not get the refusal of the log source
const joiSchema = joi.object({
    topic: joi.string().default(defaultTopic),
});

const expected = `expected one of ${acceptedLogSources.join(', ')}`;

// On the kafka log source, an idle populator still joins the shared consumer
// group and commits offsets, so another populator of the group can miss
// entries. The queue populator already stops on the ingestion log source, and
// this refusal stops it earlier, with a clear error.
const refuseUnservedLogSource = (value, helpers) => {
    const logSource = helpers.prefs.context?.queuePopulator?.logSource;
    if (logSource === undefined) {
        return helpers.message(`${extensionName} requires queuePopulator.logSource: ${expected}`);
    }
    if (!acceptedLogSources.includes(logSource)) {
        return helpers.message(`${extensionName} does not support the log source "${logSource}": ${expected}`);
    }
    return value;
};

module.exports = {
    S3BucketNotificationConfigJoiSchema: joiSchema,
    S3BucketNotificationConfigValidator:
        extensionConfigValidator(extensionName, joiSchema.custom(refuseUnservedLogSource)),
};
