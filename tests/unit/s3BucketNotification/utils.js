'use strict';

const fs = require('fs');
const os = require('os');
const path = require('path');

const sinon = require('sinon');

const singleton = require('../../../lib/Config');
const QueuePopulator = require('../../../lib/queuePopulator/QueuePopulator');

const { Config } = singleton;
const fixture = require('../lib/config/config.json');

// the variables that a test of the extension reads or changes
const ENV_NAMES = [
    'BACKBEAT_CONFIG_FILE',
    'BACKBEAT_CONFIG_OVERRIDES',
    'BACKBEAT_QUEUEPOPULATOR_EXTENSIONS',
    'EXTENSIONS_S3_BUCKET_NOTIFICATION_TOPIC',
];

const WORK_DIR_PREFIX = 'backbeat-s3bn-';
// a folder younger than this can belong to a test run that is still going
const STALE_AFTER_MS = 10 * 60 * 1000;

let savedEnv = {};
let workDir = null;

/**
 * Removes the folders that a crashed earlier run left, before the setup of the
 * test. A failed removal is logged and does not stop the setup.
 *
 * @returns {undefined}
 */
function removeStaleWorkDirs() {
    const root = os.tmpdir();
    fs.readdirSync(root).filter(name => name.startsWith(WORK_DIR_PREFIX)).forEach(name => {
        const folder = path.join(root, name);
        try {
            if (Date.now() - fs.statSync(folder).mtimeMs > STALE_AFTER_MS) {
                fs.rmSync(folder, { recursive: true, force: true });
            }
        } catch (err) {
            console.error(`could not remove ${folder}: ${err.message}`); // eslint-disable-line no-console
        }
    });
}

/**
 * Saves and clears the variables that the tests change, and removes the
 * folders that a crashed earlier run left more than 10 minutes ago, then makes
 * the folder of the temporary config files. A new folder is made each time.
 *
 * @returns {string} path of the temporary folder
 */
function setupEnv() {
    savedEnv = Object.fromEntries(ENV_NAMES.map(name => [name, process.env[name]]));
    ENV_NAMES.forEach(name => delete process.env[name]);
    removeStaleWorkDirs();
    workDir = fs.mkdtempSync(path.join(os.tmpdir(), WORK_DIR_PREFIX));
    return workDir;
}

/**
 * Restores the variables that setupEnv saved, and removes the temporary folder.
 *
 * @returns {undefined}
 */
function restoreEnv() {
    Object.entries(savedEnv).forEach(([name, value]) => {
        if (value === undefined) {
            delete process.env[name];
        } else {
            process.env[name] = value;
        }
    });
    savedEnv = {};
    if (workDir) {
        try {
            fs.rmSync(workDir, { recursive: true, force: true });
        } catch (err) {
            // a folder that stays does not change the next test: it has its own
            console.error(`could not remove ${workDir}: ${err.message}`); // eslint-disable-line no-console
        }
        workDir = null;
    }
}

/**
 * Writes a config file made from the fixture, points the environment to it
 * and loads it with a new Config. The fixture says `kafka` for the log
 * source, so each call sets the log source, `bucketd` unless the test asks
 * for another.
 *
 * @param {Object} [params] - what differs from the fixture
 * @param {*} [params.block] - the extension block of the file. With none, the
 * file has an `extensions` section and no block. A null value goes in the file
 * @param {Object|null} [params.extensions] - replaces the whole `extensions`
 * section. A null value removes the section from the file
 * @param {string} [params.logSource] - log source of the queue populator
 * @param {boolean} [params.probeServer] - false removes the probe server
 * @param {Object} [params.overrides] - value of BACKBEAT_CONFIG_OVERRIDES
 * @returns {Config} the loaded configuration
 */
function buildConfig({ block, extensions, logSource = 'bucketd', probeServer = true, overrides } = {}) {
    const content = JSON.parse(JSON.stringify(fixture));
    content.queuePopulator.logSource = logSource;
    if (!probeServer) {
        delete content.queuePopulator.probeServer;
    }
    if (extensions === null) {
        delete content.extensions;
    } else if (extensions !== undefined) {
        content.extensions = extensions;
    } else {
        content.extensions = block === undefined ? {} : { s3BucketNotification: block };
    }
    const file = path.join(workDir, 'config.json');
    fs.writeFileSync(file, JSON.stringify(content));
    process.env.BACKBEAT_CONFIG_FILE = file;
    if (overrides !== undefined) {
        process.env.BACKBEAT_CONFIG_OVERRIDES = JSON.stringify(overrides);
    } else {
        // a second call in one test must not keep the value of the first
        delete process.env.BACKBEAT_CONFIG_OVERRIDES;
    }
    return new Config();
}

const tenantArn = 'arn:scality:bucketnotif::123456789012:destination1';
const globalArn = 'arn:scality:bucketnotif:::destination1';

/**
 * Builds one rule of a bucket notification configuration, as the metadata
 * holds it.
 *
 * @param {Object} [params] - what differs from the default rule
 * @param {string} [params.arn] - destination ARN of the rule
 * @param {string[]} [params.events] - event names of the rule
 * @param {string} [params.id] - id of the rule
 * @param {Object[]} [params.filterRules] - key filter rules, if any
 * @returns {Object} the rule
 */
function buildRule({ arn = tenantArn, events = ['s3:ObjectCreated:*'], id = 'rule1', filterRules } = {}) {
    const rule = { id, events, queueArn: arn };
    if (filterRules !== undefined) {
        rule.filterRules = filterRules;
    }
    return rule;
}

/**
 * Makes the Config singleton answer `getConfigFileField` from another Config,
 * so the startup line of the populator reads the file that the test wrote.
 * The `sinon.restore()` of the test removes the stub.
 *
 * @param {Config} config - the Config that answers
 * @returns {undefined}
 */
function stubConfigFile(config) {
    sinon.stub(singleton, 'getConfigFileField').callsFake(fieldPath => config.getConfigFileField(fieldPath));
}

/**
 * @param {Object} extConfigs - extension configs, by extension name
 * @returns {QueuePopulator} a populator on the `bucketd` log source
 */
function buildPopulator(extConfigs) {
    return new QueuePopulator({}, {}, { logSource: 'bucketd' }, null, null, null, null, extConfigs);
}

module.exports = {
    stubConfigFile,
    buildPopulator,
    tenantArn,
    globalArn,
    buildRule,
    setupEnv,
    restoreEnv,
    buildConfig,
};
