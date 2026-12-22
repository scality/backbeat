const { errors, versioning } = require('@scality/arsenal');
const { wildCardForAllBuckets, internalCollectionPrefixes } = require('../constants');

const { DbPrefixes, VersionId } = versioning.VersioningConstants;

const v1Prefixes = [DbPrefixes.Master, DbPrefixes.Version];
// both prefixes are ASCII and of the same length
const v1PrefixLength = DbPrefixes.Master.length;

const userCollectionExpressions = internalCollectionPrefixes.map(prefix => ({
    $ne: [{ $indexOfBytes: ['$ns.coll', prefix, 0, Buffer.byteLength(prefix)] }, 0],
}));

// base object key of an event from its document key, the same for every document of an object
const objectKeyExpression = {
    $let: {
        vars: { id: '$documentKey._id' },
        in: {
            $cond: {
                if: { $eq: [{ $type: '$$id' }, 'string'] },
                then: {
                    $first: {
                        $split: [
                            {
                                $cond: {
                                    if: {
                                        $or: v1Prefixes.map(prefix => ({
                                            $eq: [{ $indexOfBytes: ['$$id', prefix, 0, v1PrefixLength] }, 0],
                                        })),
                                    },
                                    then: { $substrBytes: ['$$id', v1PrefixLength, -1] },
                                    else: '$$id',
                                },
                            },
                            VersionId.Separator,
                        ],
                    },
                },
                else: null,
            },
        },
    },
};

/**
 * @class PipelineFactory
 *
 * @classdesc base class for the pipeline factories
 */
class PipelineFactory {
    /**
     * @constructor
     * @param {number} locationStrippingBytesThreshold threshold for stripping location data
     */
    constructor(locationStrippingBytesThreshold) {
        this._locationStrippingBytesThreshold = locationStrippingBytesThreshold;
    }

    /**
     * Checks if an existing pipeline is valid against the current
     * factory.
     * @param {string} pipeline pipeline
     * @returns {boolean} true if the pipeline is valid
     */
    // eslint-disable-next-line no-unused-vars
    isValid(pipeline) {
        throw errors.NotImplemented;
    }

    /**
     * Extracts the list of buckets from an existing pipeline
     * @param {Object} connectorConfig connector configuration
     * @returns {string[]} list of buckets
     */
    extractBucketsFromConfig(connectorConfig) {
        const pipeline = connectorConfig.pipeline ? JSON.parse(connectorConfig.pipeline) : null;
        if (!pipeline || pipeline.length === 0) {
            return [];
        }
        if (pipeline[0].$match['ns.coll']?.$not) {
            return [wildCardForAllBuckets];
        }
        return pipeline[0].$match['ns.coll'].$in;
    }

    /**
     * Process an old connector configuration, and return
     * the list of buckets if the bucket list is valid against
     * the current pipeline factory.
     * @param {Object} oldConfig old configuration
     * @returns {string[] | null} old configuration if valid
     */
    getOldConnectorBucketList(oldConfig) {
        const bucketList = this.extractBucketsFromConfig(oldConfig);
        if (this.isValid(bucketList)) {
            return bucketList;
        }
        return null;
    }

    /**
     * Makes new connector pipeline that includes
     * buckets assigned to this connector.
     * @param {string[] | undefined} buckets buckets assigned to this connector
     * @returns {object[]} new connector pipeline
     */
    getPipeline(buckets) {
        const stage = this.getPipelineStage(buckets);
        if (!stage) {
            return [];
        }
        const pipeline = [
            stage,
            // Synthesise a top-level 'key', used as Kafka message key with the
            // bucket so that the events of an object stay ordered
            {
                $addFields: { key: objectKeyExpression },
            },
        ];
        if (this._locationStrippingBytesThreshold > 0) {
            pipeline.push({
                $set: {
                    fullDocument: {
                        $cond: {
                            if: { $gte: ['$fullDocument.value.content-length', this._locationStrippingBytesThreshold] },
                            then: {
                                $setField: {
                                    field: 'value',
                                    input: '$fullDocument',
                                    value: { $unsetField: { field: 'location', input: '$fullDocument.value' } },
                                },
                            },
                            else: '$fullDocument',
                        },
                    },
                    updateDescription: {
                        $cond: {
                            if: {
                                $gte: [
                                    '$updateDescription.updatedFields.value.content-length',
                                    this._locationStrippingBytesThreshold,
                                ],
                            },
                            then: {
                                $setField: {
                                    field: 'updatedFields',
                                    input: '$updateDescription',
                                    value: {
                                        $setField: {
                                            field: 'value',
                                            input: '$updateDescription.updatedFields',
                                            value: {
                                                $unsetField: {
                                                    field: 'location',
                                                    input: '$updateDescription.updatedFields.value',
                                                },
                                            },
                                        },
                                    },
                                },
                            },
                            else: '$updateDescription',
                        },
                    },
                },
            });
        }
        return pipeline;
    }

    /**
     * Makes connector pipeline stage, to then be used by getPipeline.
     * @param {string[] | undefined} buckets buckets assigned to this connector
     * @returns {object} connector pipeline stage
     */
    // eslint-disable-next-line no-unused-vars
    getPipelineStage(buckets) {
        throw errors.NotImplemented;
    }
}

PipelineFactory.objectKeyExpression = objectKeyExpression;
PipelineFactory.userCollectionExpressions = userCollectionExpressions;

module.exports = PipelineFactory;
