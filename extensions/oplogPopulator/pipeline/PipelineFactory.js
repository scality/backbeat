const { errors, versioning } = require('@scality/arsenal');
const { wildCardForAllBuckets } = require('../constants');

const { DbPrefixes, VersionId } = versioning.VersioningConstants;

const v1Prefixes = [DbPrefixes.Master, DbPrefixes.Version];
// both prefixes are ASCII and of the same length
const v1PrefixLength = DbPrefixes.Master.length;

// base object key of an event from its document key, the same for every document of an object
const objectKeyExpression = {
    $let: {
        vars: { id: '$documentKey._id' },
        in: {
            $cond: {
                if: { $eq: [{ $type: '$$id' }, 'string'] },
                then: {
                    $let: {
                        vars: {
                            start: {
                                $cond: {
                                    if: { $in: [{ $substrCP: ['$$id', 0, v1PrefixLength] }, v1Prefixes] },
                                    then: v1PrefixLength,
                                    else: 0,
                                },
                            },
                        },
                        in: {
                            $let: {
                                vars: { sep: { $indexOfBytes: ['$$id', VersionId.Separator, '$$start'] } },
                                in: {
                                    $substrBytes: [
                                        '$$id',
                                        '$$start',
                                        {
                                            $cond: {
                                                if: { $lt: ['$$sep', 0] },
                                                then: -1,
                                                else: { $subtract: ['$$sep', '$$start'] },
                                            },
                                        },
                                    ],
                                },
                            },
                        },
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
     * @returns {string} new connector pipeline
     */
    getPipeline(buckets) {
        const stage = this.getPipelineStage(buckets);
        if (!stage) {
            return JSON.stringify([]);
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
                    'fullDocument.value.location': {
                        $cond: {
                            if: { $gte: ['$fullDocument.value.content-length', this._locationStrippingBytesThreshold] },
                            then: '$$REMOVE',
                            else: '$fullDocument.value.location',
                        },
                    },
                    'updateDescription.updatedFields.value.location': {
                        $cond: {
                            if: {
                                $gte: [
                                    '$updateDescription.updatedFields.value.content-length',
                                    this._locationStrippingBytesThreshold,
                                ],
                            },
                            then: '$$REMOVE',
                            else: '$updateDescription.updatedFields.value.location',
                        },
                    },
                },
            });
        }
        return JSON.stringify(pipeline);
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

module.exports = PipelineFactory;
