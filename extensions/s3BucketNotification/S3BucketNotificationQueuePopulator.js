'use strict';

const QueuePopulatorExtension = require('../../lib/queuePopulator/QueuePopulatorExtension');
const config = require('../../lib/Config');
const { findSwitchSource } = require('./switchSource');

class S3BucketNotificationQueuePopulator extends QueuePopulatorExtension {
    /**
     * @constructor
     * @param {Object} params - constructor params
     * @param {Object} params.config - extension-specific configuration object
     * @param {Logger} params.logger - logger object
     * @param {Object} params.zkClient - ZooKeeper client of the populator
     */
    constructor(params) {
        super(params);
        this._zkClient = params.zkClient;
        this.log.info('s3BucketNotification switch is on', { source: findSwitchSource(config) });
    }

    /**
     * Reads one entry of the metadata log.
     *
     * @param {Object} entry - log entry
     * @param {function} cb - callback
     * @return {undefined}
     */
    filterAsync(entry, cb) {
        return cb();
    }
}

module.exports = S3BucketNotificationQueuePopulator;
