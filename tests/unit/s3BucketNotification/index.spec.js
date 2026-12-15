'use strict';

const assert = require('assert');
const { execFileSync } = require('child_process');
const path = require('path');

const extensions = require('../../../extensions');
const QueuePopulator = require('../../../lib/queuePopulator/QueuePopulator');
const { setupEnv, restoreEnv } = require('./utils');

const repositoryRoot = path.join(__dirname, '../../..');
const metricNames = [
    's3_bucket_notification_populator_events_total',
    's3_bucket_notification_populator_published_total',
];

describe('s3BucketNotification extension', () => {
    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        restoreEnv();
    });

    it('should register the extension', () => {
        const entry = require('../../../extensions/s3BucketNotification');
        assert.strictEqual(extensions.s3BucketNotification, entry);
        assert.strictEqual(entry.name, 's3BucketNotification');
        assert.strictEqual(entry.version, '1.0.0');
        assert.strictEqual(typeof entry.configValidator, 'function');
    });

    it('should export no populator hook', () => {
        const entry = require('../../../extensions/s3BucketNotification');
        assert.strictEqual(entry.queuePopulatorExtension, undefined);
    });

    // One process has one metric registry. A test that loads the metrics here
    // would change the result of the other tests of this process, so a child
    // process answers.
    it('should load no metrics with the entry file', () => {
        const script = `
            const names = process.argv.slice(1);
            const { ZenkoMetrics } = require('@scality/arsenal').metrics;
            require('./extensions');
            const isLoaded = () => Object.keys(require.cache)
                .some(file => file.endsWith('S3BucketNotificationMetrics.js'));
            const out = {
                registered: names.map(name => ZenkoMetrics.getMetric(name) !== undefined),
                loaded: isLoaded(),
            };
            require('./extensions/s3BucketNotification/S3BucketNotificationMetrics');
            out.registeredAfterLoad = names.map(name => ZenkoMetrics.getMetric(name) !== undefined);
            console.log(JSON.stringify(out));
        `;
        // ts-node is loaded as .mocharc.json does, so a TypeScript module that an entry file
        // requires does not fail in this child only
        const args = ['-r', 'ts-node/register/transpile-only', '-e', script, ...metricNames];
        const output = execFileSync(process.execPath, args,
            {
                cwd: repositoryRoot,
                encoding: 'utf-8',
                timeout: 10000,
                // the child runs the module-load code of the files it loads, and c8 sums
                // the per-process reports: it would add coverage that no test here earns
                env: { ...process.env, NODE_V8_COVERAGE: undefined },
            });
        assert.deepStrictEqual(JSON.parse(output.trim().split('\n').pop()), {
            registered: [false, false],
            loaded: false,
            registeredAfterLoad: [true, true],
        });
    });

    describe('in a queue populator', () => {
        function buildPopulator(extConfigs) {
            return new QueuePopulator({}, {}, { logSource: 'bucketd' }, null, null, null, null, extConfigs);
        }

        // restoreEnv of the outer afterEach restores this variable
        beforeEach(() => {
            process.env.BACKBEAT_QUEUEPOPULATOR_EXTENSIONS = 's3BucketNotification';
        });

        it('should load no extension when the config holds the block', () => {
            const populator = buildPopulator({ s3BucketNotification: { topic: 'topic' } });
            populator._loadExtensions();
            assert.deepStrictEqual(populator._extensions, []);
        });
    });
});
