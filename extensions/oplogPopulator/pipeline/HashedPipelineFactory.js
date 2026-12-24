const { hashedOperationTypes, versionKeyRegex } = require('../constants');
const PipelineFactory = require('./PipelineFactory');

/**
 * @class HashedPipelineFactory
 *
 * @classdesc Generates the pipeline of one hashed connector: the objects
 * whose bucket and object key hash to the connector index, so that a bucket
 * spreads over all connectors while the events of an object stay on one.
 */
class HashedPipelineFactory extends PipelineFactory {
    /**
     * Hashed connectors are never adopted as bucket list connectors.
     * @returns {boolean} false
     */
    isValid() {
        return false;
    }

    /**
     * Makes the stage selecting the objects of one connector. The `ns.coll`
     * condition stays first so that the per-bucket mode recognizes (and
     * deletes) hashed connectors.
     * @param {Object} params params
     * @param {number} params.nbConnectors number of hashed connectors
     * @param {number} params.index connector index, in [0, nbConnectors)
     * @returns {object} connector pipeline stage
     */
    getPipelineStage({ nbConnectors, index }) {
        return {
            $match: {
                // keeps ns.coll so per-bucket mode, released versions included, recognizes this connector
                'ns.coll': { $not: { $eq: null } },
                'operationType': { $in: hashedOperationTypes },
                '$and': [
                    {
                        $or: [
                            { 'fullDocument.value.key': { $exists: true } },
                            { 'updateDescription.updatedFields.value': { $exists: true } },
                        ],
                    },
                    // drops the master copies of versions, skipped downstream
                    {
                        $or: [
                            { 'documentKey._id': { $regex: versionKeyRegex } },
                            { 'fullDocument.value.isNull': true },
                            { 'updateDescription.updatedFields.value.isNull': true },
                            // update events carry no fullDocument (no updateLookup): only updatedFields applies
                            {
                                $and: [
                                    { 'fullDocument.value.versionId': { $in: [null, ''] } },
                                    { 'updateDescription.updatedFields.value.versionId': { $in: [null, ''] } },
                                ],
                            },
                        ],
                    },
                ],
                '$expr': {
                    $and: [
                        ...PipelineFactory.userCollectionExpressions,
                        // $mod keeps the sign of the (signed 64-bit) hash: connector k
                        // gets the remainders k and k - nbConnectors
                        {
                            $in: [
                                {
                                    $mod: [
                                        { $toHashedIndexKey: ['$ns.coll', PipelineFactory.objectKeyExpression] },
                                        nbConnectors,
                                    ],
                                },
                                [index, index - nbConnectors],
                            ],
                        },
                    ],
                },
            },
        };
    }
}

module.exports = HashedPipelineFactory;
