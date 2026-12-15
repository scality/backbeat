'use strict';

const assert = require('assert');
const joi = require('joi');

const fixture = require('../lib/config/config.json');
const { setupEnv, restoreEnv, buildConfig } = require('./utils');

const defaultTopic = 's3-bucket-notification-auto-0-0';

describe('S3BucketNotificationConfigValidator', () => {
    let validator;
    let schema;

    // loaded here, so that a load failure fails only the tests that need it
    before(() => {
        const module = require('../../../extensions/s3BucketNotification/S3BucketNotificationConfigValidator');
        validator = module.S3BucketNotificationConfigValidator;
        schema = module.S3BucketNotificationConfigJoiSchema;
    });

    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        restoreEnv();
    });

    const globalConfig = logSource => ({ queuePopulator: { logSource } });

    it('should apply the default topic to an empty block', () => {
        assert.deepStrictEqual(validator(globalConfig('bucketd'), {}), { topic: defaultTopic });
    });

    it('should keep the topic of the block', () => {
        assert.strictEqual(validator(globalConfig('bucketd'), { topic: 'my-topic' }).topic, 'my-topic');
    });

    ['unknown', 'enabled', 'zookeeperPath', 'zookeeperOpConcurrency', 'bucketMetastore'].forEach(key => {
        it(`should reject ${key}`, () => {
            assert.throws(() => validator(globalConfig('bucketd'), { [key]: 'value' }),
                new RegExp(`"${key}" is not allowed`));
        });
    });

    ['kafka', 'ingestion'].forEach(logSource => {
        it(`should refuse the log source ${logSource}`, () => {
            assert.throws(() => validator(globalConfig(logSource), {}),
                err => err.message.includes('s3BucketNotification') && err.message.includes(`"${logSource}"`));
        });
    });

    ['bucketd', 'dmd', 'none'].forEach(logSource => {
        it(`should accept the log source ${logSource}`, () => {
            assert.deepStrictEqual(validator(globalConfig(logSource), {}), { topic: defaultTopic });
        });
    });

    it('should refuse a config with no queuePopulator section', () => {
        assert.throws(() => validator({}, {}), /queuePopulator\.logSource/);
    });

    it('should hold the keys only in the exported schema', () => {
        assert.deepStrictEqual(joi.attempt({}, schema), { topic: defaultTopic });
    });
});

// a separate block: its tests do not depend on the module that the block above
// loads
describe('s3BucketNotification block through Config', () => {
    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        restoreEnv();
    });

    it('should load the block of the config file', () => {
        const config = buildConfig({ block: {} });
        assert.deepStrictEqual(config.extensions.s3BucketNotification, { topic: defaultTopic });
    });

    it('should apply the derived variable to a block that exists', () => {
        process.env.EXTENSIONS_S3_BUCKET_NOTIFICATION_TOPIC = 'from-env';
        const config = buildConfig({ block: {} });
        assert.strictEqual(config.extensions.s3BucketNotification.topic, 'from-env');
    });

    it('should load a block that only the overrides hold', () => {
        const config = buildConfig({ overrides: { extensions: { s3BucketNotification: {} } } });
        assert.deepStrictEqual(config.extensions.s3BucketNotification, { topic: defaultTopic });
    });

    it('should load no block from a derived variable alone', () => {
        process.env.EXTENSIONS_S3_BUCKET_NOTIFICATION_TOPIC = 'from-env';
        const config = buildConfig();
        assert(!('s3BucketNotification' in config.extensions));
    });

    it('should stop startup on the kafka log source', () => {
        assert.throws(() => buildConfig({ block: {}, logSource: 'kafka' }),
            /s3BucketNotification.*"kafka"/);
    });

    it('should require the probe server when only the tenant block exists', () => {
        assert.throws(() => buildConfig({ block: {}, probeServer: false }), /probeServer/);
        assert.doesNotThrow(() => buildConfig({ block: {} }));
    });

    it('should require the probe server when the file holds both blocks', () => {
        const extensions = { notification: fixture.extensions.notification, s3BucketNotification: {} };
        assert.throws(() => buildConfig({ extensions, probeServer: false }), /probeServer/);
        assert.doesNotThrow(() => buildConfig({ extensions }));
    });
});
