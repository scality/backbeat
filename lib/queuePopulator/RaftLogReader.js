const arsenal = require('@scality/arsenal');
const LogConsumer = arsenal.storage.metadata.bucketclient.LogConsumer;
const BucketClient = require('@scality/bucketclient').RESTClient;

const LogReader = require('./LogReader');

class RaftLogReader extends LogReader {
    constructor(params) {
        const { zkClient, kafkaConfig, bucketdConfig, httpsConfig,
                raftId, logger, extensions, extensionNames, metricsProducer, metricsHandler } = params;
        const { host, port } = bucketdConfig;
        logger.info('initializing raft log reader',
            { method: 'RaftLogReader.constructor',
              bucketdConfig, raftId });
        const _httpsConfig = httpsConfig || {};
        let bucketClient;
        if (bucketdConfig.transport === 'https') {
            bucketClient = new BucketClient(
                `${host}:${port}`, undefined, true,
                _httpsConfig.key, _httpsConfig.cert, _httpsConfig.ca);
        } else {
            bucketClient = new BucketClient(`${host}:${port}`);
        }
        const logConsumer = new LogConsumer({ bucketClient,
            raftSession: raftId,
            logger });
        super({ zkClient, kafkaConfig, logConsumer, logId: `raft_${raftId}`,
                logger, extensions, metricsProducer, metricsHandler });
        this.raftId = raftId;
        this._extensionNames = extensionNames;
    }

    getRecordLogPosition(logRes, recordIndex) {
        // A stream that manages its own offset does not number its records
        // from info.start.
        if (!logRes || !logRes.info || (logRes.log && logRes.log.getOffset)) {
            return undefined;
        }
        // The reader saves info.start plus the records read as its next
        // offset, so the record at index i has the sequence info.start + i.
        const position = logRes.info.start + recordIndex;
        if (!Number.isSafeInteger(logRes.info.start) || !Number.isSafeInteger(recordIndex) ||
            logRes.info.start < 0 || recordIndex < 0 || !Number.isSafeInteger(position)) {
            return undefined;
        }
        return position;
    }

    getLogInfo() {
        return { raftId: this.raftId };
    }

    getMetricLabels() {
        return {
            origin: this._extensionNames,
            logName: 'raft-log',
            logId: this.raftId,
        };
    }
}

module.exports = RaftLogReader;
