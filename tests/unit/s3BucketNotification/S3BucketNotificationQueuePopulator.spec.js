'use strict';

const assert = require('assert');
const sinon = require('sinon');

const { setupEnv, restoreEnv, buildConfig, stubConfigFile } = require('./utils');

const startupLine = 's3BucketNotification switch is on';

function buildLogger() {
    return { info: sinon.spy(), error: sinon.spy(), debug: sinon.spy(), warn: sinon.spy() };
}

describe('S3BucketNotificationQueuePopulator', () => {
    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        sinon.restore();
        restoreEnv();
    });

    describe('startup line', () => {
        let PopulatorClass;

        // loaded here, so that a load failure fails only the tests that need it
        before(() => {
            PopulatorClass = require('../../../extensions/s3BucketNotification')
                .queuePopulatorExtension();
        });

        it('should log the switch source once', () => {
            const config = buildConfig({ block: {} });
            stubConfigFile(config);
            const logger = buildLogger();
            new PopulatorClass({ config: {}, logger, zkClient: null });
            const calls = logger.info.getCalls().filter(call => call.args[0] === startupLine);
            assert.strictEqual(calls.length, 1);
            assert.deepStrictEqual(calls[0].args[1], { source: 'config file' });
        });
    });
});
