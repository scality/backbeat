const async = require('async');

const { jsutil, errors } = require('@scality/arsenal');

const config = require('../Config');
const BackbeatProducer = require('../BackbeatProducer');
const ReplicationQueuePopulator =
    require('../../extensions/replication/ReplicationQueuePopulator');

const { metricsExtension, metricsTypeQueued } =
    require('../../extensions/replication/constants');
const { transformKey } = require('../util/entry');

class LogReader {

    /**
     * Create a log reader object to populate kafka topics from a
     * single log source (e.g. one raft session)
     *
     * @constructor
     * @param {Object} params - constructor params
     * @param {Object} params.zkClient - zookeeper client object
     * @param {Object} params.kafkaConfig - kafka configuration object
     * @param {Object} [params.logConsumer] - log consumer object
     * @param {function} params.logConsumer.readRecords - function
     *   that fetches records from the log, called by LogReader
     * @param {String} params.logId - log source unique identifier
     * @param {Logger} params.logger - logger object
     * @param {QueuePopulatorExtension[]} params.extensions - array of
     *   queue populator extension modules
     * @param {MetricsProducer} params.metricsProducer - instance of metrics
     *   producer
     * @param {MetricsHandler} params.metricsHandler - instance of metrics
     *   handler
     * @param {ZkMetricsHandler} params.zkMetricsHandler - instance of zookeeper
     *   metrics handler
     * @param {ShadowedMasterFilter} [params.shadowedMasterFilter] - drops a
     *   master entry shadowed by the version entry written just before it
     */
    constructor(params) {
        this.zkClient = params.zkClient;
        this.kafkaConfig = params.kafkaConfig;
        this.logConsumer = params.logConsumer;
        this.pathToLogOffset = `/logState/${params.logId}/logOffset`;
        this.logOffset = null;
        this.log = params.logger;
        this._producers = {};
        this._extensions = params.extensions;
        this._mProducer = params.metricsProducer;

        // internal variable to carry over a tailable cursor across batches
        this._openLog = null;
        this._metricsHandler = params.metricsHandler;
        // TODO: use a common handler for zk metrics from all extensions
        this._zkMetricsHandler = params.zkMetricsHandler;
        this._shadowedMasterFilter = params.shadowedMasterFilter;

        this._batchTimeoutSeconds = parseInt(process.env.BATCH_TIMEOUT_SECONDS, 10) || 300;
        this._batchTimedOut = false;
    }

    _setEntryBatch(entryBatch) {
        this._extensions.forEach(ext => ext.setBatch(entryBatch));
    }

    _unsetEntryBatch() {
        this._extensions.forEach(ext => ext.unsetBatch());
    }

    setLogConsumer(logConsumer) {
        this.logConsumer = logConsumer;
    }

    /**
     * prepare the log reader before starting to populate entries
     *
     * This function may be overriden by subclasses, if source log
     * initialization is needed, in which case they must still call
     * LogReader.setup().
     *
     * @param {function} done - callback function
     * @return {undefined}
     */
    setup(done) {
        this.log.debug('setting up log source',
            {
                method: 'LogReader.setup',
                logSource: this.getLogInfo(),
            });
        this._readLogOffset((err, offset) => {
            if (err) {
                this.log.error('log source setup failed',
                    {
                        method: 'LogReader.setup',
                        logSource: this.getLogInfo(),
                    });
                return done(err);
            }
            this.logOffset = offset;
            this.log.info('log reader is ready to populate backbeat queue(s)',
                {
                    logSource: this.getLogInfo(),
                    logOffset: this.logOffset
                });
            return done();
        });
    }

    /**
     * close the log reader, free any resources opened during the
     * LogReader lifetime
     *
     * @param {function} cb - callback function
     * @return {undefined}
     */
    close(cb) {
        async.series([
            next => {
                if (this.logConsumer?.close) {
                    return this.logConsumer.close(next);
                }
                return next();
            },
            next => async.each(
                Object.values(this._producers),
                (producer, done) => producer.close(done),
                next),
        ], cb);
    }

    /**
     * get the next offset to fetch from source log (aka. log sequence
     * number)
     *
     * @return {string} the next log offset to fetch
     */
    getLogOffset() {
        return this.logOffset;
    }

    _readLogOffset(done) {
        // skip reading offset if offset is managed
        // externally (In Kafka for example)
        if (!this.isOffsetManaged()) {
            return done();
        }
        const pathToLogOffset = this.pathToLogOffset;
        return this.zkClient.getData(pathToLogOffset, (err, data) => {
            if (err) {
                this._updateZkMetrics('read', 'error');
                if (err.name !== 'NO_NODE') {
                    this.log.error(
                        'Could not fetch log offset',
                        {
                            method: 'LogReader._readLogOffset',
                            error: err,
                        });
                    return done(err);
                }
                return this.zkClient.mkdirp(pathToLogOffset, err => {
                    if (err) {
                        this.log.error(
                            'Could not pre-create path in zookeeper',
                            {
                                method: 'LogReader._readLogOffset',
                                zkPath: pathToLogOffset,
                                error: err,
                            });
                        this._updateZkMetrics('write', 'error');
                        return done(err);
                    }
                    this._updateZkMetrics('write', 'success');
                    return this._initializeLogOffset(done);
                });
            }
            if (data) {
                this._updateZkMetrics('read', 'success');
                const logOffsetNumber = Number.parseInt(data, 10);
                if (Number.isNaN(logOffsetNumber)) {
                    this.log.error(
                        'invalid stored log offset',
                        {
                            method: 'LogReader._readLogOffset',
                            zkPath: pathToLogOffset,
                            logOffset: data.toString()
                        });
                    return done(null, 1);
                }
                const logOffset = logOffsetNumber.toString();
                this.log.debug(
                    'fetched current log offset successfully',
                    {
                        method: 'LogReader._readLogOffset',
                        zkPath: pathToLogOffset,
                        logOffset,
                    });
                return done(null, logOffset);
            }
            return this._initializeLogOffset(done);
        });
    }

    _initializeLogOffset(done) {
        // TODO start at latest log offset on non-bucketd backends (dmd)
        if (config.queuePopulator.logSource !== 'bucketd') {
            return done(null, 1);
        }
        const pathToLogOffset = this.pathToLogOffset;
        this.log.debug('initializing log offset', {
            method: 'LogReader._initializeLogOffset',
            zkPath: pathToLogOffset,
        });
        return this.logConsumer.readRecords({ limit: 1 }, (err, res) => {
            if (err) {
                // FIXME: getRaftLog metadata route returns 500 when
                // its cache does not contain the queried raft
                // session. For the sake of simplicity, in order to
                // allow the populator to make progress, we choose to
                // accept errors fetching the current offset during
                // setup phase and fallback to starting from offset
                // 1. It would be better to have metadata return
                // special success statuses in such case.
                this.log.warn(
                    'error reading initial log offset, ' +
                        'default to initial offset 1', {
                            method: 'LogReader._initializeLogOffset',
                            zkPath: pathToLogOffset,
                            logOffset: 1,
                            error: err,
                        });
                return done(null, 1);
            }
            const logOffset = res.info.cseq + 1;
            this.log.info('starting after latest log sequence', {
                method: 'LogReader._initializeLogOffset',
                zkPath: pathToLogOffset,
                logOffset,
            });
            return done(null, logOffset);
        });
    }

    _writeLogOffset(logger, done) {
        const pathToLogOffset = this.pathToLogOffset;
        const offsetString = this.logOffset.toString();
        this.zkClient.setData(
            pathToLogOffset,
            Buffer.from(offsetString), -1,
            err => {
                if (err) {
                    logger.error(
                        'error saving log offset',
                        {
                            method: 'LogReader._writeLogOffset',
                            zkPath: pathToLogOffset,
                            logOffset: this.logOffset,
                        });
                    this._updateZkMetrics('write', 'error');
                    return done(err);
                }
                this._updateZkMetrics('write', 'success');
                logger.debug(
                    'saved log offset',
                    {
                        method: 'LogReader._writeLogOffset',
                        zkPath: pathToLogOffset,
                        logOffset: this.logOffset,
                    });
                return done();
            }
        );
    }

    /**
     * Process log entries, up to the maximum defined in params or
     * until the timeout is reached waiting for new entries to come
     * (if tailable oplog)
     *
     * @param {Object} [params] - parameters object
     * @param {Number} [params.maxRead] - max number of records to process
     *   from the log. Records may contain multiple entries and all entries
     *   are not queued, so the number of queued entries is not directly
     *   related to this number.
     * @param {Number} [params.timeoutMs] - timeout after which the
     *   batch will be stopped if still running (default 10000ms)
     * @param {function} done - callback when done processing the
     *   entries - done(error) or done(null, {boolean} hasMoreLog:
     *   true if there is more log to read)
     * @return {undefined}
     */
    processLogEntries(params, done) {
        const batchState = {
            logRes: null,
            logStats: {
                nbLogRecordsRead: 0,
                nbLogEntriesRead: 0,
                hasMoreLog: false,
            },
            entriesToPublish: {},
            publishedEntries: {},
            currentRecords: [],
            maxRead: params.maxRead,
            startTime: Date.now(),
            timeoutMs: params.timeoutMs,
            logger: this.log.newRequestLogger(),
        };
        // When using the RaftLogReader log consumer, The batch
        // processing can get stuck sometimes for unknown reasons.
        // As a temporary fix we set a timeout to kill the process.
        const batchTimeoutTimer = setTimeout(() => {
            this.log.error('queue populator batch timeout', {
                logStats: batchState.logStats,
            });
            // S3C doesn't currently support restarts on healthcheck failure,
            // so we just crash for now.
            if (process.env.CRASH_ON_BATCH_TIMEOUT) {
                process.emit('SIGTERM');
            } else {
                this._batchTimedOut = true;
            }
        },  this._batchTimeoutSeconds * 1000);
        async.waterfall([
            next => this._processReadRecords(params, batchState, next),
            next => this._processPrepareEntries(batchState, next),
            next => this._processFilterEntries(batchState, next),
            next => this._processPublishEntries(batchState, next),
            next => this._processSaveLogOffset(batchState, next),
        ],
            err => {
                clearTimeout(batchTimeoutTimer);
                if (err) {
                    return done(err);
                }
                const queuedEntries = {};
                const { publishedEntries } = batchState;
                Object.keys(publishedEntries).forEach(topic => {
                    queuedEntries[topic] = publishedEntries[topic].length;
                });
                const stats = {
                    readRecords: batchState.logStats.nbLogRecordsRead,
                    readEntries: batchState.logStats.nbLogEntriesRead,
                    skippedRecords: batchState.logStats.skippedRecords,
                    hasMoreLog: batchState.logStats.hasMoreLog,
                    queuedEntries,
                };
                // Use heuristics to log when:
                // - at least one entry is pushed to any topic
                // - many records have been skipped
                // - the batch took a significant time to complete.
                const useInfoLevel =
                    Object.keys(stats.queuedEntries).length > 0 ||
                    stats.skippedRecords > 1000;
                const endLog = batchState.logger.end();
                const logFunc = (useInfoLevel ? endLog.info : endLog.debug)
                    .bind(endLog);
                logFunc('batch completed', {
                    stats,
                    logSource: this.getLogInfo(),
                    logOffset: this.getLogOffset(),
                });
                return done(null, stats.hasMoreLog);
            });
        return undefined;
    }

    /* eslint-disable no-param-reassign */

    _processReadRecords(params, batchState, done) {
        if (this._openLog) {
            // an open tailable cursor already exists: reuse it
            batchState.logRes = this._openLog;
            return done();
        }
        const { logger } = batchState;
        const readOptions = {};
        if (this.logOffset !== undefined) {
            readOptions.startSeq = this.logOffset;
        }
        if (params && params.maxRead !== undefined) {
            // only has effect for non-tailable oplog
            readOptions.limit = params.maxRead;
        }
        logger.debug('reading records', { readOptions });
        return this.logConsumer.readRecords(readOptions, (err, res) => {
            if (err) {
                logger.error(
                    'error while reading log records',
                    {
                        method: 'LogReader._processReadRecords',
                        params, error: err,
                    });
                return done(err);
            }
            logger.debug(
                'readRecords callback',
                {
                    method: 'LogReader._processReadRecords',
                    params
                });
            batchState.logRes = res;
            if (res.tailable) {
                // carry tailable cursor over for future batches
                this._openLog = res;
            }
            return done();
        });
    }

    _processPrepareEntries(batchState, done) {
        const { logRes, logStats, logger } = batchState;

        // for raft log only
        if (logRes.info && logRes.info.start === null) {
            return done(null);
        }

        let shipBatchCb;
        const dataEventHandler = record => {
            logger.debug('received log data', {
                nbEntries: record.entries.length,
                timestamp: record.timestamp,
            });
            logStats.nbLogRecordsRead += 1;

            if (record.timestamp) {
                const timestamp = new Date(record.timestamp).getTime() / 1000;
                this._metricsHandler.logTimestamp(this.getMetricLabels(), timestamp);
            }
            batchState.currentRecords.push(record);
            // Pause tailable streams when reaching the record batch
            // limit, as those streams do not emit 'end' events but
            // continuously send 'data' events as they come.
            if (logRes.tailable &&
                logStats.nbLogRecordsRead >= batchState.maxRead) {
                logStats.hasMoreLog = true;
                logger.debug('ending batch', {
                    method: 'LogReader._processPrepareEntries',
                    reason: 'limit on number of read records reached',
                    readRecords: logStats.nbLogRecordsRead,
                });
                return shipBatchCb();
            }
            return undefined;
        };
        const errorEventHandler = err => {
            logger.error('error fetching entries from log', {
                method: 'LogReader._processPrepareEntries',
                error: err,
            });
            return shipBatchCb(err);
        };
        const endEventHandler = () => {
            if (logStats.nbLogRecordsRead >= batchState.maxRead) {
                logStats.hasMoreLog = true;
            }
            logger.debug('ending record stream', {
                method: 'LogReader._processPrepareEntries',
            });
            return shipBatchCb();
        };
        logRes.log.on('data', dataEventHandler);
        logRes.log.on('error', errorEventHandler);
        logRes.log.on('end', endEventHandler);

        if (logRes.tailable) {
            //
            // For tailable oplog, set an interval check to timely end
            // and ship the current batch "timeoutMs" after the
            // beginning of the batch.
            //
            // This should guarantee regular updates to the stored
            // offset in zookeeper, while allowing a batch enough time
            // to maximize its rate of consumption of log messages
            // (deemed useful to reduce startup time).
            //
            const checker = setInterval(() => {
                const now = Date.now();
                if (now >= batchState.startTime + batchState.timeoutMs) {
                    logger.debug('ending batch', {
                        method: 'LogReader._processPrepareEntries',
                        reason: 'batch timeout reached',
                        readRecords: logStats.nbLogRecordsRead,
                    });
                    shipBatchCb();
                }
            }, 1000);
            shipBatchCb = jsutil.once(err => {
                logRes.log.pause();
                logRes.log.removeListener('data', dataEventHandler);
                logRes.log.removeListener('error', errorEventHandler);
                logRes.log.removeListener('end', endEventHandler);
                clearInterval(checker);
                done(err);
            });
        } else {
            shipBatchCb = jsutil.once(done);
            // for raft log
            logRes.log.on('info', info => {
                logger.debug('received record stream "info" event', {
                    method: 'LogReader._processPrepareEntries',
                    info,
                });
                logRes.info = info;
            });
        }
        if (logRes.tailable && logRes.log.isPaused()) {
            logger.debug('resuming tailable cursor', {
                method: 'LogReader._processPrepareEntries',
            });
            logRes.log.resume();
        }
        if (logRes.log.getSkipCount) {
            logStats.initialSkipCount = logRes.log.getSkipCount();
        }
        return undefined;
    }

    isSupportedOperation(record) {
        // Check if the given record’s method is supported by this LogReader.
        // Currently, only methods with an method ID < 10 are supported.
        // This is intentional so that any future methods (>= 10) that are
        // not explicitly supported will be rejected by default.
        // List of methods defined in Metadata/lib/protocol.json.
        return !record.method || record.method < 10;
    }

    /**
     * Give the position in the log of the record at `recordIndex` of the
     * batch. Each reader gives it in the way its own log numbers records,
     * so the base class has none.
     *
     * @param {Object} logRes - result of the read that holds the batch
     * @param {number} recordIndex - index of the record in the batch
     * @return {number|undefined} position of the record, undefined when
     *   the batch does not give a usable one
     */
    getRecordLogPosition(logRes, recordIndex) { // eslint-disable-line no-unused-vars
        throw errors.NotImplemented.customizeDescription(
            `${this.constructor.name} does not give a log position`);
    }

    _processLogEntry(batchState, record, entry, cb, recordIndex, entryIndex) {
        if (!this.isSupportedOperation(record)) {
            this.log.debug('skipping unsupported operation',
                {
                    method: 'LogReader._processLogEntry',
                    record,
                    entry,
                });
            return cb();
        }

        // removing the v1 metadata prefix if it exists
        const key = transformKey(entry.key);
        const shadowed = this._shadowedMasterFilter?.isShadowed(
            { type: entry.type, bucket: record.db, key, value: entry.value });
        if (shadowed) {
            this.log.debug('skipping master entry shadowed by its version entry', {
                method: 'LogReader._processLogEntry',
                bucket: record.db,
                key,
            });
            return cb();
        }

        function _executeFilter(ext, entry, cb) {
            if (typeof ext.filterAsync === 'function') {
                ext.filterAsync(entry, cb);
            } else {
                ext.filter(entry);
                process.nextTick(cb);
            }
        }
        return async.eachSeries(this._extensions, (ext, next) => {
            const overheadFields = {
                ...entry.overhead,
                commitTimestamp: record.timestamp,
                opTimestamp: entry.timestamp,
            };
            const entryToFilter = {
                type: entry.type,
                bucket: record.db,
                key,
                value: entry.value,
                logReader: this,
                overheadFields,
            };
            // Opt-in: some extensions publish the whole entry, which a new
            // field would change for them.
            if (ext.needsLogPosition === true) {
                let offset;
                try {
                    offset = this.getRecordLogPosition(batchState.logRes, recordIndex);
                } catch (err) {
                    // a reader that cannot give a position fails the batch
                    // instead of throwing out of a stream event handler
                    return next(err);
                }
                if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(entryIndex) || entryIndex < 0) {
                    this.log.error('no log position for a record of the batch', {
                        method: 'LogReader._processLogEntry',
                        logSource: this.getLogInfo(),
                        bucket: record.db,
                        key,
                        recordIndex,
                        entryIndex,
                        offset,
                    });
                    return next(errors.InternalError.customizeDescription(
                        'no log position for a record of the batch'));
                }
                entryToFilter.logPosition = { offset, entryIndex };
            }
            return _executeFilter(ext, entryToFilter, next);
        }, cb);
    }

    _filterEntries(batchState, record, cb, recordIndex) {
        const { logStats } = batchState;

        return async.eachOfSeries(record.entries, (entry, entryIndex, next) => {
            logStats.nbLogEntriesRead += 1;
            return this._processLogEntry(batchState, record, entry, next, recordIndex, entryIndex);
        }, cb);
    }

    _processFilterEntry(batchState, record, done, recordIndex) {
        if (!record || !record.entries) {
            return done();
        }
        const { entriesToPublish } = batchState;
        this._setEntryBatch(entriesToPublish);
        return this._filterEntries(batchState, record, err => {
            this._unsetEntryBatch();
            if (err) {
                this.log.error('error filtering entries from log', {
                    method: 'LogReader._processFilterEntries',
                    error: err,
                });
                return done(err);
            }
            return done();
        }, recordIndex);
    }

    _processFilterEntries(batchState, done) {
        const { currentRecords } = batchState;
        if (!currentRecords || !currentRecords.length) {
            return done();
        }
        return async.eachOfSeries(currentRecords,
            (rec, recordIndex, next) => this._processFilterEntry(batchState, rec, next, recordIndex),
            err => {
                if (err) {
                    this.log.error('error filtering entries from log', {
                        method: 'LogReader._processFilterEntries',
                        error: err,
                    });
                    return done(err);
                }
                return done();
            }
        );
    }

    _setupProducer(topic, done) {
        if (this._producers[topic] !== undefined) {
            return process.nextTick(done);
        }
        const producer = new BackbeatProducer({
            kafka: { hosts: this.kafkaConfig.hosts },
            maxRequestSize: this.kafkaConfig.maxRequestSize,
            compressionType: this.kafkaConfig.compressionType,
            requiredAcks: this.kafkaConfig.requiredAcks,
            producerParams: this.kafkaConfig.producerParams,
            topic,
        });
        producer.once('error', done);
        producer.once('ready', () => {
            this.log.debug('producer is ready',
                {
                    kafkaConfig: this.kafkaConfig,
                    topic,
                });
            producer.removeAllListeners('error');
            producer.on('error', err => {
                this.log.error('error from backbeat producer',
                    { topic, error: err });
            });
            this._producers[topic] = producer;
            done();
        });
        return undefined;
    }

    _processPublishEntries(batchState, done) {
        const { entriesToPublish, logRes, logStats, logger } = batchState;

        // for raft log only
        if (logRes.info && logRes.info.start === null) {
            return done();
        }

        if (logRes.log.getOffset) {
            batchState.nextLogOffset = logRes.log.getOffset();
        } else {
            batchState.nextLogOffset =
                logRes.info.start + logStats.nbLogRecordsRead;
        }
        if (logStats.initialSkipCount !== undefined) {
            const finalSkipCount = logRes.log.getSkipCount();
            logStats.skippedRecords =
                finalSkipCount - logStats.initialSkipCount;
        }
        return async.each(Object.keys(entriesToPublish), (topic, done) => {
            const topicEntries = entriesToPublish[topic];
            if (topicEntries.length === 0) {
                return done();
            }
            return async.series([
                done => this._setupProducer(topic, done),
                done => this._producers[topic].send(topicEntries, done),
            ], err => {
                if (err) {
                    logger.error(
                        'error publishing entries from log to topic',
                        {
                            method: 'LogReader._processPublishEntries',
                            topic,
                            entryCount: topicEntries.length,
                            error: err,
                        }
                    );
                    const labels = Object.assign({},
                        this.getMetricLabels(),
                        { publishStatus: 'FAILURE' }
                    );
                    this._metricsHandler.messages(labels, topicEntries.length);
                    return done(err);
                }
                logger.debug('entries published successfully to topic',
                    {
                        method: 'LogReader._processPublishEntries',
                        topic, entryCount: topicEntries.length
                    });
                batchState.publishedEntries[topic] = topicEntries;
                const labels = Object.assign({},
                    this.getMetricLabels(),
                    { publishStatus: 'SUCCESS' }
                );
                this._metricsHandler.messages(labels, topicEntries.length);
                return done();
            });
        }, err => {
            // TODO: On error, produce error metrics
            if (err) {
                return done(err);
            }
            // Find the CRR Class extension
            const crrExtension = this._extensions.find(ext => (
                ext instanceof ReplicationQueuePopulator
            ));
            if (crrExtension) {
                const extMetrics = crrExtension.getAndResetMetrics();
                if (Object.keys(extMetrics).length > 0) {
                    this._mProducer.publishMetrics(extMetrics,
                        metricsTypeQueued, metricsExtension, () => { });
                }
            }
            return done();
        });
    }

    /**
     * Determine if the log offset should be updated.
     * @param {Object} logRes - Log response object
     * @param {Number} nextLogOffset - Next log offset
     * @returns {Boolean} - True if the log offset should be updated
     */
    _shouldUpdateLogOffset(logRes, nextLogOffset) {
        return nextLogOffset !== undefined &&
            nextLogOffset !== this.logOffset &&
            (!logRes.log.reachedUnpublishedListing || logRes.log.reachedUnpublishedListing());
    }

    /**
     * Update metrics for Raft backend.
     * @param {Object} logInfo - Log information object
     * @returns {undefined}
     */
    _updateMetrics(logInfo) {
        const logSize = logInfo.cseq || logInfo.end;
        this._metricsHandler.logReadOffset(this.getMetricLabels(), this.logOffset);
        this._metricsHandler.logSize(this.getMetricLabels(), logSize);
    }
    
    _processSaveLogOffset(batchState, done) {
        const { logRes, nextLogOffset, logger } = batchState;

        if (!this.isOffsetManaged()) {
            this.logConsumer.storeOffsets();
            return done();
        } else if (this.isOffsetManaged() && this._shouldUpdateLogOffset(logRes, nextLogOffset)) {
            this.logOffset = nextLogOffset;

            // Update metrics for Raft backend
            if (logRes.info) {
                this._updateMetrics(logRes.info);
            }

            return this._writeLogOffset(logger, done);
        }

        // No offset update required
        return process.nextTick(() => done());
    }

    _updateZkMetrics(op, status) {
        if (this._zkMetricsHandler && this._zkMetricsHandler.onZookeeperOp) {
            this._zkMetricsHandler.onZookeeperOp(op, status);
        }
    }

    /* eslint-enable no-param-reassign */

    /**
     * return an object containing useful info about the log
     * source. The default implementation returns an empty object,
     * subclasses may override to provide source-specific info.
     *
     * @return {object} log info object
     */
    getLogInfo() {
        return {};
    }

    /**
     * return an object to include as part of metric labels
     * @return {object} labels to include
     */
    getMetricLabels() {
        return {};
    }

    /**
     * Return an object of the current status of each producer.
     * @returns {Object<string, Boolean>} map of producer statuses
     */
    getProducerStatus() {
        const statuses = {};
        Object.keys(this._producers).forEach(topic => {
            statuses[topic] = this._producers[topic].isReady();
        });
        return statuses;
    }

    batchProcessTimedOut() {
        return this._batchTimedOut;
    }

    isLogConsumerReady() {
        return this.logConsumer?.isReady?.() ?? true;
    }

    /**
     * Return a boolean value indicating whether the offset is managed
     * by the log reader. This means that the log reader is responsible
     * for updating the offset in zookeeper.
     *
     * The base class implementation returns true. Subclasses should
     * override this method if the offset is managed externally.
     *
     * @returns {boolean} true if the offset is managed by the log reader
     */
    isOffsetManaged() {
        return true;
    }
}

module.exports = LogReader;
