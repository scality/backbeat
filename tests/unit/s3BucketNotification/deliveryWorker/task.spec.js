'use strict';

const assert = require('assert');
const path = require('path');
const { spawn } = require('child_process');

const { setupEnv, restoreEnv, buildConfig } = require('../utils');

const rootFolder = path.join(__dirname, '../../../..');
const taskFile = path.join(rootFolder, 'extensions/s3BucketNotification/deliveryWorker/task.js');

// runs the process with the config that the test built, and gives its exit
// code and its output. The sources include TypeScript, so the process loads
// the transpiler as the test runner does
function runTask() {
    return new Promise((resolve, reject) => {
        const args = ['-r', 'ts-node/register/transpile-only', taskFile];
        const child = spawn(process.execPath, args, { cwd: rootFolder, env: { ...process.env } });
        let output = '';
        const timer = setTimeout(() => {
            child.kill('SIGKILL');
            reject(new Error(`the process did not exit: ${output}`));
        }, 20000);
        child.stdout.on('data', data => { output += data; });
        child.stderr.on('data', data => { output += data; });
        child.on('error', reject);
        child.on('close', code => {
            clearTimeout(timer);
            resolve({ code, output });
        });
    });
}

describe('delivery worker task', function describeTask() {
    this.timeout(30000);

    beforeEach(() => {
        setupEnv();
    });

    afterEach(() => {
        restoreEnv();
    });

    it('should exit with code 1 without its block', async () => {
        buildConfig();
        const { code, output } = await runTask();
        assert.strictEqual(code, 1);
        assert(output.includes('extensions.s3BucketNotification'), output);
    });

    it('should exit with code 1 without a sender', async () => {
        buildConfig({ block: {} });
        const { code, output } = await runTask();
        assert.strictEqual(code, 1);
        assert(output.includes('no Kafka client'), output);
    });
});
