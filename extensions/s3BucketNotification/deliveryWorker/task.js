'use strict';

const tracing = require('../../../lib/tracing');
tracing.init();

const werelogs = require('werelogs');

const config = require('../../../lib/Config');
const { createDeliveryParts } = require('./deliveryParts');
const { runDeliveryWorker } = require('./runDeliveryWorker');

const log = new werelogs.Logger('Backbeat:S3BucketNotificationDeliveryWorker:task');
werelogs.configure({
    level: config.log.logLevel,
    dump: config.log.dumpLevel,
});

let worker = null;
let stopping = false;

runDeliveryWorker({ config, createParts: createDeliveryParts, log }).then(started => {
    worker = started;
    if (stopping) {
        stop();
    }
}, error => {
    log.error('error starting the delivery worker', {
        method: 'deliveryWorker.task',
        error: error.message,
    });
    process.exit(1);
});

function stop() {
    worker.stop().then(() => {
        tracing.close().finally(() => process.exit(0));
    }, error => {
        log.error('failed to exit properly', { error: error.message });
        process.exit(1);
    });
}

process.on('SIGTERM', () => {
    log.info('received SIGTERM, exiting');
    if (stopping) {
        return;
    }
    stopping = true;
    if (worker) {
        stop();
    }
});
