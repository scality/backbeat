const { promisify } = require('util');
const async = require('async');
const { v4: uuid } = require('uuid');
const { GetBucketReplicationCommand } = require('@aws-sdk/client-s3');

const errors = require('@scality/arsenal').errors;
const jsutil = require('@scality/arsenal').jsutil;
const ObjectMD = require('@scality/arsenal').models.ObjectMD;
const ObjectQueueEntry = require('../../../lib/models/ObjectQueueEntry');
const BackbeatMetadataProxy = require('../../../lib/BackbeatMetadataProxy');

const ReplicateObject = require('./ReplicateObject');
const {
    GetObjectCommand,
    MultipleBackendPutObjectCommand,
    MultipleBackendDeleteObjectCommand,
    MultipleBackendInitiateMPUCommand,
    MultipleBackendAbortMPUCommand,
    MultipleBackendPutMPUPartCommand,
    MultipleBackendCompleteMPUCommand,
    MultipleBackendPutObjectTaggingCommand,
    MultipleBackendDeleteObjectTaggingCommand,
    addContentLengthMiddleware,
    attachReqUids,
} = require('@scality/cloudserverclient');
const getExtMetrics = require('../utils/getExtMetrics');
const { metricsExtension, metricsTypeQueued } = require('../constants');

const getMetadata = promisify(BackbeatMetadataProxy.prototype.getMetadata);

const MPU_GCP_MAX_PARTS = 1024;

// BACKBEAT_INJECT_REPLICATION_ERROR_RATE variable can be set to randomly introduce errors.
// When set, the value is the target percentage of errors.
const BACKBEAT_INJECT_REPLICATION_ERROR_RATE = process.env.BACKBEAT_INJECT_REPLICATION_ERROR_RATE / 100;

// When BACKBEAT_INJECT_REPLICATION_ERROR_RATE is set, BACKBEAT_INJECT_REPLICATION_ERRORS
// variable can be set to choose which "operations" get random errors. This is comma-separated
// list of: copyObject, copyPart, deleteObject, putTag and deletetag.
const BACKBEAT_INJECT_REPLICATION_ERRORS = (process.env.BACKBEAT_INJECT_REPLICATION_ERRORS || 'copyObject').split(',');

const BACKBEAT_INJECT_REPLICATION_ERROR_COPYPART =
    BACKBEAT_INJECT_REPLICATION_ERROR_RATE && BACKBEAT_INJECT_REPLICATION_ERRORS.includes('copyPart');
const BACKBEAT_INJECT_REPLICATION_ERROR_COPYOBJ =
    BACKBEAT_INJECT_REPLICATION_ERROR_RATE && BACKBEAT_INJECT_REPLICATION_ERRORS.includes('copyObject');
const BACKBEAT_INJECT_REPLICATION_ERROR_DELOBJ =
    BACKBEAT_INJECT_REPLICATION_ERROR_RATE && BACKBEAT_INJECT_REPLICATION_ERRORS.includes('deleteObject');
const BACKBEAT_INJECT_REPLICATION_ERROR_PUTTAG =
    BACKBEAT_INJECT_REPLICATION_ERROR_RATE && BACKBEAT_INJECT_REPLICATION_ERRORS.includes('putTag');
const BACKBEAT_INJECT_REPLICATION_ERROR_DELTAG =
    BACKBEAT_INJECT_REPLICATION_ERROR_RATE && BACKBEAT_INJECT_REPLICATION_ERRORS.includes('deleteTag');

class MultipleBackendTask extends ReplicateObject {
    _getReplicationEndpointType() {
        return this.destConfig.replicationEndpoint.type;
    }

    async _setupRolesOnce(entry, log) {
        log.debug('getting bucket replication', { entry: entry.getLogInfo() });
        const entryRolesString = entry.getReplicationRoles(entry.getReplicationBackend());
        let errMessage;
        let entryRoles;
        if (entryRolesString !== undefined) {
            entryRoles = entryRolesString.split(',');
        }
        if (entryRoles === undefined || entryRoles.length > 2) {
            errMessage =
                'expecting no more than two roles in bucket replication ' +
                'configuration when replicating to an external location';
            log.error(errMessage, {
                method: 'MultipleBackendTask._setupRolesOnce',
                entry: entry.getLogInfo(),
                roles: entryRolesString,
            });
            throw errors.BadRole.customizeDescription(errMessage);
        }
        this.sourceRole = entryRoles[0];

        this._setupSourceClients(this.sourceRole, log);

        const command = new GetBucketReplicationCommand({
            Bucket: entry.getBucket(),
        });
        attachReqUids(command, log.getSerializedUids());

        let data;
        try {
            data = await this.S3source.send(command);
        } catch (err) {
            log.error('error getting replication configuration from S3', {
                method: 'MultipleBackendTask._setupRolesOnce',
                entry: entry.getLogInfo(),
                origin: 'source',
                peer: this.sourceConfig.s3,
                error: err.message,
                httpStatus: err.$metadata?.httpStatusCode,
            });
            err.origin = 'source';
            throw err;
        }

        const replicationEnabled = data.ReplicationConfiguration.Rules.some(
            rule =>
                rule.Status === 'Enabled' && entry.getObjectKey().startsWith(rule.Filter?.Prefix ?? rule.Prefix ?? ''),
        );
        if (!replicationEnabled) {
            errMessage = 'replication disabled for object';
            log.debug(errMessage, {
                method: 'MultipleBackendTask._setupRolesOnce',
                entry: entry.getLogInfo(),
            });
            throw errors.PreconditionFailed.customizeDescription(errMessage);
        }
        const roles = data.ReplicationConfiguration.Role.split(',');
        if (roles.length > 2) {
            errMessage =
                'expecting no more than two roles in bucket replication ' +
                'configuration when replicating to an external location';
            log.error(errMessage, {
                method: 'MultipleBackendTask._setupRolesOnce',
                entry: entry.getLogInfo(),
                roles,
            });
            throw errors.BadRole.customizeDescription(errMessage);
        }
        if (roles[0] !== entryRoles[0]) {
            log.error('role in replication entry for source does not match role in bucket replication configuration', {
                method: 'MultipleBackendTask._setupRolesOnce',
                entry: entry.getLogInfo(),
                entryRole: entryRoles[0],
                bucketRole: roles[0],
            });
            throw errors.BadRole;
        }
    }

    async _refreshSourceEntry(sourceEntry, log) {
        const params = {
            bucket: sourceEntry.getBucket(),
            objectKey: sourceEntry.getObjectKey(),
            versionId: sourceEntry.getEncodedVersionId() || 'null',
        };
        let blob;
        try {
            blob = await getMetadata.call(this.backbeatSourceProxy, params, log);
        } catch (err) {
            log.error('error getting metadata blob from S3', {
                method: 'MultipleBackendTask._refreshSourceEntry',
                error: err,
            });
            throw err;
        }
        const parsedEntry = ObjectQueueEntry.createFromBlob(blob.Body);
        if (parsedEntry.error) {
            log.error('error parsing metadata blob', {
                error: parsedEntry.error,
                method: 'MultipleBackendTask._refreshSourceEntry',
            });
            throw errors.InternalError.customizeDescription('error parsing metadata blob');
        }
        return new ObjectQueueEntry(
            sourceEntry.getBucket(),
            sourceEntry.getObjectVersionedKey(),
            parsedEntry.result,
        ).setReplicationBackend(sourceEntry.getReplicationBackend());
    }

    /**
     * Used when an operation performed in the process of replicating a
     * multipart upload fails.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _handleMPUFailure(sourceEntry, uploadId, log, cb) {
        this._multipleBackendAbortMPU(sourceEntry, uploadId, log, err => {
            if (err) {
                log.error('an error occurred when aborting a MPU', {
                    method: 'MultipleBackendTask._handleMPUFailure',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'target',
                    peer: this.destBackbeatHost,
                    error: err.message,
                });
                return cb(err);
            }
            log.info('aborted a MPU', {
                method: 'MultipleBackendTask._handleMPUFailure',
                entry: sourceEntry.getLogInfo(),
            });
            return cb();
        });
    }

    /**
     * This is a retry wrapper for calling _getRangeAndPutMPUPartOnce.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} range - The range to get an object with
     * @param {Number} partNumber - The part number for the current part
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _getRangeAndPutMPUPart(sourceEntry, range, partNumber, uploadId, log, cb) {
        if (BACKBEAT_INJECT_REPLICATION_ERROR_COPYPART) {
            if (Math.random() < BACKBEAT_INJECT_REPLICATION_ERROR_RATE) {
                return process.nextTick(() => cb(new Error('Replication error')));
            }
        }

        return this.retry(
            {
                actionDesc: 'stream part data',
                logFields: { entry: sourceEntry.getLogInfo(), range },
                actionFunc: done =>
                    this._getRangeAndPutMPUPartOnce(sourceEntry, range, partNumber, uploadId, log, done),
                shouldRetryFunc: err => err.retryable,
                log,
            },
            cb,
        );
    }

    /**
     * Get the ranged object, calculate the data's size, then put the part.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {Object} [range] - The range to get an object with
     * @param {Number} range.start - The start byte range
     * @param {Number} range.end - The end byte range
     * @param {Number} partNumber - The part number for the current part
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Werelogs} log - The logger instance
     * @param {Function} done - The callback to call
     * @return {undefined}
     */
    _getRangeAndPutMPUPartOnce(sourceEntry, range, partNumber, uploadId, log, done) {
        log.debug('getting object range', {
            entry: sourceEntry.getLogInfo(),
            range,
        });
        const doneOnce = jsutil.once(done);
        // A 0-byte object has no range, otherwise range is inclusive.
        const size = range ? range.end - range.start + 1 : 0;
        if (size === 0) {
            return this._putMPUPart(
                sourceEntry,
                undefined,
                0,
                uploadId,
                partNumber,
                log,
                undefined,
                undefined,
                doneOnce,
            );
        }

        const abortController = new AbortController();
        const command = new GetObjectCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            VersionId: sourceEntry.getEncodedVersionId() || 'null',
            // A 0-byte part has no range.
            Range: range && `bytes=${range.start}-${range.end}`,
            LocationConstraint: sourceEntry.getDataStoreName(),
            RequestUids: log.getSerializedUids(),
        });

        const startReadTime = Date.now();
        return this.backbeatSource
            .send(command, { abortSignal: abortController.signal })
            .then(data =>
                this._putMPUPart(
                    sourceEntry,
                    data.Body,
                    size,
                    uploadId,
                    partNumber,
                    log,
                    abortController,
                    startReadTime,
                    doneOnce,
                ),
            )
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                if (err.$metadata?.httpStatusCode === 404) {
                    return doneOnce(err);
                }
                log.error('an error occurred on getObject from S3', {
                    method: 'MultipleBackendTask._getRangeAndPutMPUPartOnce',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'source',
                    peer: this.sourceConfig.s3,
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                return doneOnce(err);
            });
    }

    /**
     * Wrapper for aborting an MPU which uses exponential backoff retry.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} uploadId - The MPU upload ID to abort
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _multipleBackendAbortMPU(sourceEntry, uploadId, log, cb) {
        this.retry(
            {
                actionDesc: 'abort multipart upload',
                logFields: { entry: sourceEntry.getLogInfo() },
                actionFunc: done => this._multipleBackendAbortMPUOnce(sourceEntry, uploadId, log, done),
                shouldRetryFunc: err => err.retryable,
                log,
            },
            cb,
        );
    }

    /**
     * Attempt to abort the given MPU on the source.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} uploadId - The MPU upload ID to abort
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _multipleBackendAbortMPUOnce(sourceEntry, uploadId, log, cb) {
        log.debug('aborting multipart upload', {
            entry: sourceEntry.getLogInfo(),
            uploadId,
        });
        const doneOnce = jsutil.once(cb);
        const command = new MultipleBackendAbortMPUCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            UploadId: uploadId,
            RequestUids: log.getSerializedUids(),
        });

        return this.backbeatSource
            .send(command)
            .then(() => doneOnce())
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                log.error('an error occurred aborting multipart upload', {
                    method: 'MultipleBackendTask._multipleBackendAbortMPUOnce',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'source',
                    peer: this.destBackbeatHost,
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                return doneOnce(err);
            });
    }

    /**
     * Perform a multipart upload.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Stream} data - The incoming message of the get request
     * @param {Werelogs} log - The logger instance
     * @param {Function} doneOnce - The callback to call
     * @return {undefined}
     */
    _completeMPU(sourceEntry, uploadId, data, log, doneOnce) {
        const command = new MultipleBackendCompleteMPUCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            VersionId: sourceEntry.getEncodedVersionId() || 'null',
            UserMetaData: sourceEntry.getUserMetadata(),
            ContentType: sourceEntry.getContentType(),
            CacheControl: sourceEntry.getCacheControl() || undefined,
            ContentDisposition: sourceEntry.getContentDisposition() || undefined,
            ContentEncoding: sourceEntry.getContentEncoding() || undefined,
            ContentLanguage: sourceEntry.getContentLanguage() || undefined,
            UploadId: uploadId,
            Tags: JSON.stringify(sourceEntry.getTags()),
            Body: JSON.stringify(data),
            RequestUids: log.getSerializedUids(),
        });

        return this.backbeatSource
            .send(command)
            .then(data => {
                sourceEntry.setReplicationSiteDataStoreVersionId(sourceEntry.getReplicationBackend(), data.versionId);
                return doneOnce();
            })
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                log.error('an error occurred on completing MPU to S3', {
                    method: 'MultipleBackendTask._completeMPU',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'target',
                    peer: this.destBackbeatHost,
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                // Attempt to abort the MPU, but pass the error from
                // multipleBackendCompleteMPU because that operation's result
                // should determine the replication's success or failure.
                return this._handleMPUFailure(sourceEntry, uploadId, log, () => doneOnce(err));
            });
    }

    /**
     * Get the ranged object, calculate the data's size, then put the part.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {ReadableStream} body - The body of the data
     * @param {Number} size - The size of the content
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Number} partNumber - The part number of the part
     * @param {Werelogs} log - The logger instance
     * @param {AbortController} abortController - The abort controller for the source GET request
     * @param {Number} readStartTime - The timestamp when the read started
     * @param {Function} doneOnce - The callback to call
     * @return {undefined}
     */
    _putMPUPart(sourceEntry, body, size, uploadId, partNumber, log, abortController, readStartTime, doneOnce) {
        let sourceStreamAborted = false;
        let destRequestAborted = false;

        if (body) {
            body.on('error', err => {
                if (!sourceStreamAborted) {
                    sourceStreamAborted = true;
                    destRequestAborted = true;
                    if (abortController) {
                        abortController.abort();
                    }
                    if (err.$metadata?.httpStatusCode === 404) {
                        return doneOnce(errors.ObjNotFound);
                    }
                    // eslint-disable-next-line no-param-reassign
                    err.origin = 'source';
                    log.error('an error occurred when streaming MPU part data from S3', {
                        entry: sourceEntry.getLogInfo(),
                        method: 'MultipleBackendTask._putMPUPart',
                        origin: 'source',
                        peer: this.sourceConfig.s3,
                        error: err.message,
                    });
                    return doneOnce(err);
                }
                return undefined;
            });
            body.on('end', () => {
                this._publishReadMetrics(size, readStartTime);
            });
            log.debug('putting data', { entry: sourceEntry.getLogInfo() });
        }

        const command = new MultipleBackendPutMPUPartCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            PartNumber: partNumber,
            UploadId: uploadId,
            Body: body,
            RequestUids: log.getSerializedUids(),
        });
        addContentLengthMiddleware(command, size);

        const writeStartTime = Date.now();
        return this.backbeatSource
            .send(command)
            .then(data => {
                this._publishDataWriteMetrics(size, sourceEntry, writeStartTime);
                return doneOnce(null, data);
            })
            .catch(err => {
                if (!destRequestAborted) {
                    destRequestAborted = true;
                    if (abortController) {
                        abortController.abort();
                        sourceStreamAborted = true;
                    }
                    if (body && body.destroy) {
                        body.destroy();
                    }
                    // eslint-disable-next-line no-param-reassign
                    err.origin = 'source';
                    log.error('an error occurred on putting MPU part to S3', {
                        method: 'MultipleBackendTask._putMPUPart',
                        entry: sourceEntry.getLogInfo(),
                        origin: 'target',
                        peer: this.destBackbeatHost,
                        error: err.message,
                        httpStatus: err.$metadata?.httpStatusCode,
                    });
                }
                return doneOnce(err);
            });
    }

    _getAndPutMultipartUpload(sourceEntry, log, cb) {
        this.retry(
            {
                actionDesc: 'stream multipart data',
                logFields: { entry: sourceEntry.getLogInfo() },
                actionFunc: done => this._getAndPutMultipartUploadOnce(sourceEntry, log, done),
                shouldRetryFunc: err => err.retryable,
                log,
                noTimeout: true,
            },
            cb,
        );
    }

    _initiateMPU(sourceEntry, log, cb) {
        // If using Azure backend, create a unique ID to use as the block ID.
        if (this._getReplicationEndpointType() === 'azure') {
            const uploadId = uuid().replace(/-/g, '');
            return setImmediate(() => cb(null, uploadId));
        }
        const command = new MultipleBackendInitiateMPUCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            VersionId: sourceEntry.getEncodedVersionId() || 'null',
            UserMetaData: sourceEntry.getUserMetadata(),
            ContentType: sourceEntry.getContentType(),
            CacheControl: sourceEntry.getCacheControl() || undefined,
            ContentDisposition: sourceEntry.getContentDisposition() || undefined,
            ContentEncoding: sourceEntry.getContentEncoding() || undefined,
            ContentLanguage: sourceEntry.getContentLanguage() || undefined,
            Tags: JSON.stringify(sourceEntry.getTags()),
            RequestUids: log.getSerializedUids(),
        });

        return this.backbeatSource
            .send(command)
            .then(data => cb(null, data.uploadId))
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                log.error('an error occurred on initating MPU to S3', {
                    method: 'MultipleBackendTask._initiateMPU',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'target',
                    peer: this.destBackbeatHost,
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                return cb(err);
            });
    }

    /**
     * Get a byte range size for an object of the given content length, such
     * that the range count does not exceed 1024 elements (i.e.
     * MPU_GCP_MAX_PARTS).
     * @param {Number} contentLen - The content length of the whole object
     * @return {Number} The range size to use
     */
    _getGCPRangeSize(contentLen) {
        let rangeSize = this._getRangeSize(contentLen);
        if (contentLen / rangeSize > MPU_GCP_MAX_PARTS) {
            const pow = Math.pow(2, Math.ceil(Math.log(contentLen) / Math.log(2)));
            rangeSize = Math.ceil(pow / MPU_GCP_MAX_PARTS);
        }
        return rangeSize;
    }

    /**
     * Get a byte range size for an object of the given content length, such
     * that the range size sums to the content length when multiplied by a value
     * between 1 and 10000. This has the effect of creating MPU parts of the
     * given range size. This method also optimizes for the subsequent range
     * requests by returning a range size that is an interval of MB or GB.
     * @param {Number} contentLen - The content length of the whole object
     * @return {Number} The range size to use
     */
    _getRangeSize(contentLen) {
        let rangeSize = 1024 * 1024 * 16; // Default 16MB part size.
        if (contentLen <= rangeSize) {
            return contentLen;
        }
        // Target creation of an MPU that is between a 2 and 1000 parts.
        while (contentLen / rangeSize > 1000) {
            // When given a very large object we want to allow use of up to 10K
            // parts, so we limit the part size to 512MB here.
            if (rangeSize >= 1024 * 1024 * 512) {
                break;
            }
            rangeSize *= 2;
        }
        // If the object is large enough to exceed 10K parts of 512MB, then at
        // this point we need to increase the part size such that the largest
        // object size of 5TB can be accounted for.
        while (contentLen / rangeSize > 10000) {
            rangeSize *= 2;
        }
        return rangeSize;
    }

    /**
     * Get byte ranges for an object of the given content length, such that the
     * range count does not exceed 1024 parts if replicating to GCP or does not
     * exceed 10000 parts otherwise.
     * @param {Number} contentLen - The content length of the whole object
     * @param {Boolean} isGCP - Whether the object is being replicated to GCP
     * @return {Array} The array of byte ranges.
     */
    _getRanges(contentLen, isGCP) {
        if (contentLen === 0) {
            // 0-byte object has no range. However we still want to put a single
            // part so the range in the subsequent GET request is undefined.
            return [null];
        }
        const size = isGCP ? this._getGCPRangeSize(contentLen) : this._getRangeSize(contentLen);
        const ranges = [];
        let start = 0;
        let end = 0;
        while (end < contentLen - 1) {
            end = start + size - 1;
            if (end < contentLen - 1) {
                ranges.push({ start, end });
                start = end + 1;
            }
        }
        ranges.push({ start, end: contentLen - 1 });
        return ranges;
    }

    /**
     * Perform a multipart upload using ranged get object requests.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Werelogs} log - The logger instance
     * @param {Function} doneOnce - The callback to call
     * @return {undefined}
     */
    _completeRangedMPU(sourceEntry, uploadId, log, doneOnce) {
        const isGCP = this._getReplicationEndpointType() === 'gcp';
        const isAzure = this._getReplicationEndpointType() === 'azure';
        const ranges = this._getRanges(sourceEntry.getContentLength(), isGCP);
        const mpuConcLimit = this.repConfig.queueProcessor.mpuPartsConcurrency;
        return async.timesLimit(
            ranges.length,
            mpuConcLimit,
            (n, next) =>
                this._getRangeAndPutMPUPart(sourceEntry, ranges[n], n + 1, uploadId, log, (err, data) => {
                    if (err) {
                        if (sourceEntry.getReplicationIsNFS()) {
                            const putPartErr = err;
                            return this._checkMPUState(sourceEntry, uploadId, log, err => {
                                if (err) {
                                    return next(err);
                                }
                                return next(putPartErr);
                            });
                        }
                        return next(err);
                    }
                    const res = {
                        PartNumber: [parseInt(data.partNumber, 10)],
                        ETag: [data.ETag],
                    };
                    if (isAzure) {
                        res.NumberSubParts = [data.numberSubParts];
                    }
                    if (sourceEntry.getReplicationIsNFS()) {
                        // Check that the object state did not change upon
                        // succesffuly putting part data to the destination.
                        return this._checkMPUState(sourceEntry, uploadId, log, err => next(err, res));
                    }
                    return next(null, res);
                }),
            (err, data) => {
                if (err) {
                    // eslint-disable-next-line no-param-reassign
                    err.origin = 'source';
                    log.error('an error occurred on putting MPU part to S3', {
                        method: 'MultipleBackendTask._completeRangedMPU',
                        entry: sourceEntry.getLogInfo(),
                        origin: 'target',
                        peer: this.destBackbeatHost,
                        error: err.message,
                        httpStatus: err.$metadata?.httpStatusCode,
                    });
                    // Attempt to abort the MPU, but pass an error from
                    // multipleBackendPutMPUPart because that operation's result
                    // should determine the replication's success or failure.
                    return this._handleMPUFailure(sourceEntry, uploadId, log, () => doneOnce(err));
                }
                return this._completeMPU(sourceEntry, uploadId, data, log, doneOnce);
            },
        );
    }

    /**
     * Wrapper for handling an ongoing MPU.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {String} uploadId - The upload ID of the initiated MPU
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _checkMPUState(sourceEntry, uploadId, log, cb) {
        return this._checkObjectState(sourceEntry, log, err => {
            if (err) {
                if (!err.InvalidObjectState && err.name !== 'InvalidObjectState') {
                    return cb(err);
                }
                // The latest object has different content so an attempt at CRR
                // will fail in CloudServer. We can safely skip this entry
                // because it is not the latest object.
                return this._multipleBackendAbortMPU(sourceEntry, uploadId, log, () => cb(errors.InvalidObjectState));
            }
            return cb();
        });
    }

    _getAndPutMultipartUploadOnce(sourceEntry, log, cb) {
        const doneOnce = jsutil.once(cb);
        log.debug('replicating MPU data', { entry: sourceEntry.getLogInfo() });
        if (sourceEntry.getReplicationIsNFS()) {
            return this._checkObjectState(sourceEntry, log, err => {
                if (err) {
                    return doneOnce(err);
                }
                return this._sendInitiateMPU(sourceEntry, log, doneOnce);
            });
        }
        return this._sendInitiateMPU(sourceEntry, log, doneOnce);
    }

    /**
     * Send the initiate MPU request and then complete the MPU.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {Werelogs} log - The logger instance
     * @param {Function} doneOnce - The callback to call
     * @return {undefined}
     */
    _sendInitiateMPU(sourceEntry, log, doneOnce) {
        return this._initiateMPU(sourceEntry, log, (err, uploadId) => {
            if (err) {
                return doneOnce(err);
            }
            const extMetrics = getExtMetrics(this.site, sourceEntry.getContentLength(), sourceEntry);
            this.mProducer.publishMetrics(extMetrics, metricsTypeQueued, metricsExtension, () => {});
            return this._completeRangedMPU(sourceEntry, uploadId, log, doneOnce);
        });
    }

    _getAndPutObject(sourceEntry, log, cb) {
        const partLogger = this.logger.newRequestLogger(log.getUids());
        const extMetrics = getExtMetrics(this.site, sourceEntry.getContentLength(), sourceEntry);
        this.mProducer.publishMetrics(extMetrics, metricsTypeQueued, metricsExtension, () => {});

        if (BACKBEAT_INJECT_REPLICATION_ERROR_COPYOBJ) {
            if (Math.random() < BACKBEAT_INJECT_REPLICATION_ERROR_RATE) {
                return process.nextTick(() => cb(new Error('Replication error')));
            }
        }

        return this.retry(
            {
                actionDesc: 'stream object data',
                logFields: { entry: sourceEntry.getLogInfo() },
                actionFunc: done => this._getAndPutObjectOnce(sourceEntry, partLogger, done),
                shouldRetryFunc: err => err.retryable,
                log: partLogger,
            },
            cb,
        );
    }

    _getAndPutObjectOnce(sourceEntry, log, done) {
        log.debug('getting object data', { entry: sourceEntry.getLogInfo() });
        const doneOnce = jsutil.once(done);
        const size = sourceEntry.getContentLength();
        if (size === 0) {
            log.debug('putting object', { entry: sourceEntry.getLogInfo() });
            if (sourceEntry.getReplicationIsNFS()) {
                return this._checkObjectState(sourceEntry, log, err => {
                    if (err) {
                        return doneOnce(err);
                    }
                    return this._sendMultipleBackendPutObject(sourceEntry, size, null, log, doneOnce);
                });
            }
            return this._sendMultipleBackendPutObject(sourceEntry, size, null, log, doneOnce);
        }

        const abortController = new AbortController();
        let sourceStreamAborted = false;

        const command = new GetObjectCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            VersionId: sourceEntry.getEncodedVersionId() || 'null',
            LocationConstraint: sourceEntry.getDataStoreName(),
            RequestUids: log.getSerializedUids(),
        });

        const readStartTime = Date.now();
        return this.backbeatSource
            .send(command, { abortSignal: abortController.signal })
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                if (err.$metadata?.httpStatusCode === 404) {
                    log.error('the source object was not found', {
                        method: 'MultipleBackendTask._getAndPutObjectOnce',
                        entry: sourceEntry.getLogInfo(),
                        origin: 'source',
                        peer: this.sourceConfig.s3,
                        error: err.message,
                        httpStatus: err.$metadata?.httpStatusCode,
                    });
                } else {
                    log.error('an error occurred getting object from S3', {
                        method: 'MultipleBackendTask._getAndPutObjectOnce',
                        entry: sourceEntry.getLogInfo(),
                        origin: 'source',
                        peer: this.sourceConfig.s3,
                        error: err.message,
                        httpStatus: err.$metadata?.httpStatusCode,
                    });
                }
                return doneOnce(err);
            })
            .then(data => {
                const incomingMsg = data.Body;
                incomingMsg.on('end', () => {
                    this._publishReadMetrics(size, readStartTime);
                });
                incomingMsg.on('error', err => {
                    if (!sourceStreamAborted) {
                        sourceStreamAborted = true;
                        abortController.abort();
                        // eslint-disable-next-line no-param-reassign
                        err.origin = 'source';
                        if (err.$metadata?.httpStatusCode === 404) {
                            log.error('the source object was not found', {
                                method: 'MultipleBackendTask._getAndPutObjectOnce',
                                entry: sourceEntry.getLogInfo(),
                                origin: 'source',
                                peer: this.sourceConfig.s3,
                                error: err.message,
                                httpStatus: err.$metadata?.httpStatusCode,
                            });
                            return doneOnce(errors.ObjNotFound);
                        }
                        log.error('an error occurred when streaming data from S3', {
                            entry: sourceEntry.getLogInfo(),
                            method: 'MultipleBackendTask._getAndPutObjectOnce',
                            origin: 'source',
                            peer: this.sourceConfig.s3,
                            error: err.message,
                        });
                        return doneOnce(err);
                    }
                    return undefined;
                });

                log.debug('putting object', { entry: sourceEntry.getLogInfo() });
                const putDone = err => {
                    if (err && !sourceStreamAborted) {
                        sourceStreamAborted = true;
                        abortController.abort();
                        if (incomingMsg.destroy) {
                            incomingMsg.destroy();
                        }
                    }
                    return doneOnce(err);
                };

                if (sourceEntry.getReplicationIsNFS()) {
                    return this._checkObjectState(sourceEntry, log, err => {
                        if (err) {
                            return putDone(err);
                        }
                        return this._sendMultipleBackendPutObject(sourceEntry, size, incomingMsg, log, putDone);
                    });
                }
                return this._sendMultipleBackendPutObject(sourceEntry, size, incomingMsg, log, putDone);
            });
    }

    /**
     * Get the source object metadata and ensure the latest object MD5 hash is
     * the same as the entry.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _checkObjectState(sourceEntry, log, cb) {
        return this._getSourceMD(sourceEntry, log, (err, res) => {
            if (err && err.name === 'ObjNotFound' && !sourceEntry.getIsDeleteMarker()) {
                // The source object was unexpectedly deleted, so we skip CRR
                // here.
                return cb(errors.InvalidObjectState);
            }
            if (err) {
                return cb(err);
            }
            let metadata;
            try {
                metadata = JSON.parse(res.Body);
            } catch (e) {
                log.error('malformed metadata from source', {
                    error: e.message,
                });
                return cb(errors.InternalError);
            }
            const objMD = new ObjectMD(metadata);
            if (objMD.getContentMd5() !== sourceEntry.getContentMd5()) {
                // The latest object has different content so an attempt at CRR
                // will fail in CloudServer. We can safely skip this entry
                // because it is not the latest object.
                return cb(errors.InvalidObjectState);
            }
            return cb();
        });
    }

    /**
     * Get the source object's metadata.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _getSourceMD(sourceEntry, log, cb) {
        this.backbeatSourceProxy.getMetadata(
            {
                bucket: sourceEntry.getBucket(),
                objectKey: sourceEntry.getObjectKey(),
                versionId: sourceEntry.getEncodedVersionId() || 'null',
            },
            log,
            cb,
        );
    }

    /**
     * Send the put object request to Cloudserver.
     * @param {ObjectQueueEntry} sourceEntry - The source object entry
     * @param {Number} size - The size of object to stream
     * @param {StreamingBlobPayloadOutputTypes} incomingMsg - The stream of data to put
     * @param {Werelogs} log - The logger instance
     * @param {Function} doneOnce - The callback to call
     * @return {undefined}
     */
    _sendMultipleBackendPutObject(sourceEntry, size, incomingMsg, log, doneOnce) {
        const command = new MultipleBackendPutObjectCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            CanonicalID: sourceEntry.getOwnerId(),
            ContentMD5: sourceEntry.getContentMd5(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            VersionId: sourceEntry.getEncodedVersionId() || 'null',
            UserMetaData: sourceEntry.getUserMetadata(),
            ContentType: sourceEntry.getContentType() || undefined,
            CacheControl: sourceEntry.getCacheControl() || undefined,
            ContentDisposition: sourceEntry.getContentDisposition() || undefined,
            ContentEncoding: sourceEntry.getContentEncoding() || undefined,
            ContentLanguage: sourceEntry.getContentLanguage() || undefined,
            Tags: JSON.stringify(sourceEntry.getTags()),
            Body: incomingMsg,
            RequestUids: log.getSerializedUids(),
        });
        addContentLengthMiddleware(command, size);

        const writeStartTime = Date.now();
        return this.backbeatSource
            .send(command)
            .then(data => {
                sourceEntry.setReplicationSiteDataStoreVersionId(sourceEntry.getReplicationBackend(), data.versionId);

                this._publishDataWriteMetrics(size, sourceEntry, writeStartTime);
                return doneOnce(null, data);
            })
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                return doneOnce(err);
            });
    }

    _putObjectTagging(sourceEntry, log, cb) {
        if (BACKBEAT_INJECT_REPLICATION_ERROR_PUTTAG) {
            if (Math.random() < BACKBEAT_INJECT_REPLICATION_ERROR_RATE) {
                return process.nextTick(() => cb(new Error('Replication error')));
            }
        }

        return this.retry(
            {
                actionDesc: 'send object tagging XML data',
                entry: sourceEntry,
                logFields: { entry: sourceEntry.getLogInfo() },
                actionFunc: done => this._putObjectTaggingOnce(sourceEntry, log, done),
                shouldRetryFunc: err => err.retryable,
                log,
            },
            cb,
        );
    }

    _putObjectTaggingOnce(sourceEntry, log, cb) {
        const doneOnce = jsutil.once(cb);
        log.debug('replicating object tags', {
            entry: sourceEntry.getLogInfo(),
        });
        const command = new MultipleBackendPutObjectTaggingCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            DataStoreVersionId: sourceEntry.getReplicationSiteDataStoreVersionId(sourceEntry.getReplicationBackend()),
            Tags: JSON.stringify(sourceEntry.getTags()),
            SourceBucket: sourceEntry.getBucket(),
            SourceVersionId: sourceEntry.getVersionId(),
            ReplicationEndpointSite: this.site,
            RequestUids: log.getSerializedUids(),
        });

        const writeStartTime = Date.now();
        return this.backbeatSource
            .send(command)
            .then(data => {
                sourceEntry.setReplicationSiteDataStoreVersionId(sourceEntry.getReplicationBackend(), data.versionId);
                // TODO : follow-up BB-730 to provide better metrics
                this._publishMetadataWriteMetrics(JSON.stringify(sourceEntry.getTags()), writeStartTime);
                return doneOnce();
            })
            .catch(err => {
                log.error('an error occurred putting object tagging to S3', {
                    method: 'MultipleBackendTask._putObjectTaggingOnce',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'target',
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                return doneOnce(err);
            });
    }

    _deleteObjectTagging(sourceEntry, log, cb) {
        if (BACKBEAT_INJECT_REPLICATION_ERROR_DELTAG) {
            if (Math.random() < BACKBEAT_INJECT_REPLICATION_ERROR_RATE) {
                return process.nextTick(() => cb(new Error('Replication error')));
            }
        }

        return this.retry(
            {
                actionDesc: 'delete object tagging',
                logFields: { entry: sourceEntry.getLogInfo() },
                actionFunc: done => this._deleteObjectTaggingOnce(sourceEntry, log, done),
                shouldRetryFunc: err => err.retryable,
                log,
            },
            cb,
        );
    }

    _deleteObjectTaggingOnce(sourceEntry, log, cb) {
        const doneOnce = jsutil.once(cb);
        log.debug('replicating delete object tagging', {
            entry: sourceEntry.getLogInfo(),
        });
        const command = new MultipleBackendDeleteObjectTaggingCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            DataStoreVersionId: sourceEntry.getReplicationSiteDataStoreVersionId(sourceEntry.getReplicationBackend()),
            SourceBucket: sourceEntry.getBucket(),
            SourceVersionId: sourceEntry.getVersionId(),
            ReplicationEndpointSite: this.site,
            RequestUids: log.getSerializedUids(),
        });

        const writeStartTime = Date.now();
        return this.backbeatSource
            .send(command)
            .then(data => {
                sourceEntry.setReplicationSiteDataStoreVersionId(sourceEntry.getReplicationBackend(), data.versionId);
                // TODO : follow-up BB-730 to provide better metrics
                this._publishMetadataWriteMetrics('', writeStartTime);
                return doneOnce();
            })
            .catch(err => {
                log.error('an error occurred on deleting object tagging', {
                    method: 'MultipleBackendTask._deleteObjectTaggingOnce',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'target',
                    peer: this.destBackbeatHost,
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                return doneOnce(err);
            });
    }

    _putDeleteMarker(sourceEntry, log, cb) {
        if (BACKBEAT_INJECT_REPLICATION_ERROR_DELOBJ) {
            if (Math.random() < BACKBEAT_INJECT_REPLICATION_ERROR_RATE) {
                return process.nextTick(() => cb(new Error('Replication error')));
            }
        }

        return this.retry(
            {
                actionDesc: 'put delete marker',
                logFields: { entry: sourceEntry.getLogInfo() },
                actionFunc: done => this._putDeleteMarkerOnce(sourceEntry, log, done),
                shouldRetryFunc: err => err.retryable,
                log,
            },
            cb,
        );
    }

    _putDeleteMarkerOnce(sourceEntry, log, cb) {
        const doneOnce = jsutil.once(cb);
        log.debug('replicating delete marker', {
            entry: sourceEntry.getLogInfo(),
        });
        if (sourceEntry.getReplicationIsNFS()) {
            return this._checkObjectState(sourceEntry, log, err => {
                if (err && err.name !== 'ObjNotFound') {
                    // If it is a non-versioned object, the object will not be
                    // found. However we still want to replicate a delete
                    // marker.
                    return doneOnce(err);
                }
                return this._sendMultipleBackendDeleteObject(sourceEntry, log, doneOnce);
            });
        }
        return this._sendMultipleBackendDeleteObject(sourceEntry, log, doneOnce);
    }

    /**
     * Send a delete object request to the source.
     * @param {ObjectQueueEntry} sourceEntry - The object entry
     * @param {Werelogs} log - The logger instance
     * @param {Function} doneOnce - The callback to call
     * @return {undefined}
     */
    _sendMultipleBackendDeleteObject(sourceEntry, log, doneOnce) {
        const command = new MultipleBackendDeleteObjectCommand({
            Bucket: sourceEntry.getBucket(),
            Key: sourceEntry.getObjectKey(),
            StorageType: this._getReplicationEndpointType(),
            StorageClass: this.site,
            RequestUids: log.getSerializedUids(),
        });

        const writeStartTime = Date.now();
        return this.backbeatSource
            .send(command)
            .then(() => {
                // TODO : follow-up BB-730 to provide better metrics
                this._publishMetadataWriteMetrics('', writeStartTime);
                return doneOnce();
            })
            .catch(err => {
                // eslint-disable-next-line no-param-reassign
                err.origin = 'source';
                log.error('an error occurred on putting delete marker to S3', {
                    method: 'MultipleBackendTask._putDeleteMarkerOnce',
                    entry: sourceEntry.getLogInfo(),
                    origin: 'target',
                    peer: this.destBackbeatHost,
                    error: err.message,
                    httpStatus: err.$metadata?.httpStatusCode,
                });
                return doneOnce(err);
            });
    }

    /**
     * Sets up the clients used for data and metadata requests to the source
     * CloudServer.
     * @param {ObjectQueueEntry} entry - The source object entry
     * @param {Werelogs} log - The logger instance
     * @param {Function} cb - The callback to call
     * @return {undefined}
     */
    _setupClients(entry, log, cb) {
        // Sets up source clients using the role from the replication
        // configuration if the authentication type is as such.
        return this._setupRoles(entry, log).then(() => cb(), cb);
    }

    processQueueEntry(sourceEntry, kafkaEntry, done) {
        const log = this.logger.newRequestLogger();
        const content = sourceEntry.getReplicationContent();
        log.debug('processing entry', { entry: sourceEntry.getLogInfo() });

        return async.waterfall(
            [
                next => this._setupClients(sourceEntry, log, next),
                next =>
                    this._refreshSourceEntry(sourceEntry, log).then(
                        res => next(null, res),
                        err => {
                            if (
                                err.name === 'ObjNotFound' &&
                                sourceEntry.getReplicationIsNFS() &&
                                !sourceEntry.getIsDeleteMarker()
                            ) {
                                // The object was deleted before entry is processed, we
                                // can safely skip this entry.
                                return next(errors.InvalidObjectState);
                            }
                            return next(err);
                        },
                    ),
                (refreshedEntry, next) => {
                    const lastModified = new Date(refreshedEntry.getLastModified());
                    this.metricsHandler.rpo(
                        {
                            serviceName: this.serviceName,
                            location: this.site,
                        },
                        (Date.now() - lastModified) / 1000,
                    );

                    if (sourceEntry.getIsDeleteMarker()) {
                        return this._putDeleteMarker(sourceEntry, log, next);
                    }
                    const status = refreshedEntry.getReplicationSiteStatus(sourceEntry.getReplicationBackend());
                    log.debug('refreshed entry site replication info', {
                        entry: refreshedEntry.getLogInfo(),
                        site: this.site,
                        siteStatus: status,
                        content,
                    });
                    if (status === 'COMPLETED' && content.includes('DATA')) {
                        const errMessage =
                            'skipping replication: replication status is ' +
                            `already COMPLETED on the location ${this.site}`;
                        log.warn(errMessage, {
                            entry: refreshedEntry.getLogInfo(),
                        });
                        return next(errors.InvalidObjectState.customizeDescription(errMessage));
                    }
                    // Only put/delete tags if object was previously
                    // replicated. Otherwise we replicate the whole object
                    // which should also replicate the updated tags.
                    const dataStoreVersionId = sourceEntry.getReplicationSiteDataStoreVersionId(
                        sourceEntry.getReplicationBackend(),
                    );
                    if (content.includes('PUT_TAGGING') && dataStoreVersionId) {
                        return this._putObjectTagging(sourceEntry, log, next);
                    }
                    if (content.includes('DELETE_TAGGING') && dataStoreVersionId) {
                        return this._deleteObjectTagging(sourceEntry, log, next);
                    }
                    // Do a multipart upload when either the size is above
                    // a threshold or the source object is itself a MPU.
                    //
                    // FIXME: object ETag for MPUs is an aggregate from
                    // each part's ETag, which does not allow the current
                    // implementation to check the data integrity when
                    // doing ranged PUTs. Also in the current
                    // implementation we are forced to send an ETag for a
                    // multiple backend putObject(), which only matches if
                    // the object is not a MPU, so we cannot use this
                    // route for MPUs as-is without recomputing a new
                    // checksum, which is not the case today (hence the
                    // MPU check below).
                    if (
                        sourceEntry.getContentLength() / 1000000 >= this.repConfig.queueProcessor.minMPUSizeMB ||
                        sourceEntry.isMultipartUpload()
                    ) {
                        return this._getAndPutMultipartUpload(sourceEntry, log, next);
                    }
                    return this._getAndPutObject(sourceEntry, log, next);
                },
            ],
            err =>
                this._handleReplicationOutcome(err, sourceEntry, null, kafkaEntry, log).then(
                    result => (result === null ? done() : done(null, result)),
                    done,
                ),
        );
    }

    async _handleReplicationOutcome(err, sourceEntry, destEntry, kafkaEntry, log) {
        if (!err) {
            log.debug('replication succeeded for object, publishing replication status as COMPLETED', {
                entry: sourceEntry.getLogInfo(),
            });
            this._publishReplicationStatus(sourceEntry, 'COMPLETED', { kafkaEntry, log });
            return { committable: false };
        }
        if (
            err.BadRole ||
            err.name === 'BadRole' ||
            (err.origin === 'source' &&
                (err.NoSuchEntity ||
                    err.name === 'NoSuchEntity' ||
                    err.AccessDenied ||
                    err.name === 'AccessDenied' ||
                    err.InvalidAccessKeyId ||
                    err.name === 'InvalidAccessKeyId'))
        ) {
            log.error('replication failed permanently for object, processing skipped', {
                failMethod: err.method,
                entry: sourceEntry.getLogInfo(),
                origin: err.origin,
                error: err.description,
            });
            return null;
        }
        if (err.ObjNotFound || err.name === 'ObjNotFound') {
            log.info('replication skipped: source object version does not exist', {
                entry: sourceEntry.getLogInfo(),
            });
            return null;
        }
        if (err.InvalidObjectState || err.name === 'InvalidObjectState') {
            log.info('replication skipped: invalid object state', { entry: sourceEntry.getLogInfo() });
            return null;
        }
        log.debug('replication failed permanently for object, publishing replication status as FAILED', {
            failMethod: err.method,
            entry: sourceEntry.getLogInfo(),
            error: err.description,
        });
        this._publishReplicationStatus(sourceEntry, 'FAILED', {
            log,
            reason: err.description,
            kafkaEntry,
        });
        return { committable: false };
    }
}

module.exports = MultipleBackendTask;
