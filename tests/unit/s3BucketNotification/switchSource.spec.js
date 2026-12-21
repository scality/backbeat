'use strict';

const assert = require('assert');

const { setupEnv, restoreEnv, buildConfig } = require('./utils');

const configFile = 'config file';
const overrides = 'BACKBEAT_CONFIG_OVERRIDES';
const block = { extensions: { s3BucketNotification: {} } };

describe('findSwitchSource', () => {
    let findSwitchSource;

    // loaded here, so that a load failure fails only the tests that need it
    before(() => {
        ({ findSwitchSource } = require('../../../extensions/s3BucketNotification/switchSource'));
    });

    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        restoreEnv();
    });

    it('should name the config file', () => {
        const config = buildConfig({ block: { topic: 'from-file' } });
        assert.strictEqual(findSwitchSource(config), configFile);
    });

    it('should name the config file when an override changes a key', () => {
        const config = buildConfig({
            block: { topic: 'from-file' },
            overrides: { extensions: { s3BucketNotification: { topic: 'from-override' } } },
        });
        assert.strictEqual(config.extensions.s3BucketNotification.topic, 'from-override');
        assert.strictEqual(findSwitchSource(config), configFile);
    });

    it('should name the overrides when they create the block', () => {
        const config = buildConfig({ extensions: {}, overrides: block });
        assert(config.extensions.s3BucketNotification);
        assert.strictEqual(findSwitchSource(config), overrides);
    });

    it('should name the overrides when the file has no extensions section', () => {
        const config = buildConfig({ extensions: null, overrides: block });
        assert(config.extensions.s3BucketNotification);
        assert.strictEqual(findSwitchSource(config), overrides);
    });

    it('should name the overrides when the file holds a null block', () => {
        const config = buildConfig({ block: null, overrides: block });
        assert(config.extensions.s3BucketNotification);
        assert.strictEqual(findSwitchSource(config), overrides);
    });

    it('should name the config file for an empty block', () => {
        const config = buildConfig({ block: {} });
        assert.strictEqual(findSwitchSource(config), configFile);
    });

    it('should name the overrides when the file holds an array and an override creates the block', () => {
        const config = buildConfig({ block: [], overrides: block });
        assert(config.extensions.s3BucketNotification);
        assert.strictEqual(findSwitchSource(config), overrides);
    });
});

// a separate block: this test does not call the helper, so it does not depend
// on the module that the block above loads
describe('switch of the s3BucketNotification extension', () => {
    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        restoreEnv();
    });

    it('should leave the switch off on a null override', () => {
        const config = buildConfig({
            block: {},
            overrides: { extensions: { s3BucketNotification: null } },
        });
        assert(!('s3BucketNotification' in config.extensions));
    });
});
