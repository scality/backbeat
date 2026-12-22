const assert = require('assert');

const HashedPipelineFactory = require('../../../../extensions/oplogPopulator/pipeline/HashedPipelineFactory');
const MultipleBucketsPipelineFactory = require('../../../../extensions/oplogPopulator/pipeline/MultipleBucketsPipelineFactory');
const { objectKeyExpression } = require('../../../../extensions/oplogPopulator/pipeline/PipelineFactory');
const locationStrippingStage = require('../../../utils/locationStrippingStage');

describe('HashedPipelineFactory', () => {
    const factory = new HashedPipelineFactory(0);

    it('should select the objects of one connector', () => {
        assert.deepStrictEqual(factory.getPipelineStage({ nbConnectors: 4, index: 1 }), {
            $match: {
                'ns.coll': { $not: { $eq: null } },
                'operationType': { $in: ['insert', 'update', 'replace'] },
                '$and': [
                    {
                        $or: [
                            { 'fullDocument.value.key': { $exists: true } },
                            { 'updateDescription.updatedFields.value': { $exists: true } },
                        ],
                    },
                    {
                        $or: [
                            { 'documentKey._id': { $regex: '\\x00' } },
                            { 'fullDocument.value.isNull': true },
                            { 'updateDescription.updatedFields.value.isNull': true },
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
                        { $ne: [{ $indexOfBytes: ['$ns.coll', 'mpuShadowBucket', 0, 15] }, 0] },
                        { $ne: [{ $indexOfBytes: ['$ns.coll', '__', 0, 2] }, 0] },
                        { $in: [{ $mod: [{ $toHashedIndexKey: ['$ns.coll', objectKeyExpression] }, 4] }, [1, -3]] },
                    ],
                },
            },
        });
    });

    it('should keep the shared stages after the connector stage', () => {
        const pipeline = new HashedPipelineFactory(100).getPipeline({ nbConnectors: 1, index: 0 });
        assert.strictEqual(pipeline.length, 3);
        assert(pipeline[1].$addFields);
        assert.deepStrictEqual(pipeline[2], locationStrippingStage(100));
    });

    it('should not adopt connectors as bucket lists', () => {
        assert.strictEqual(factory.isValid(['bucket']), false);
    });

    it('should be recognized and deleted by the per-bucket mode', () => {
        const config = { pipeline: JSON.stringify(factory.getPipeline({ nbConnectors: 4, index: 1 })) };
        assert.strictEqual(new MultipleBucketsPipelineFactory(0).getOldConnectorBucketList(config), null);
    });

    it('should recognize connectors excluding internal collections with a regex', () => {
        const config = {
            pipeline: JSON.stringify([
                {
                    $match: {
                        'ns.coll': { $not: { $regex: '^(mpuShadowBucket|__).*' } },
                        'operationType': { $in: ['insert', 'update', 'replace'] },
                        '$expr': {
                            $in: [{ $mod: [{ $toHashedIndexKey: ['$ns.coll', objectKeyExpression] }, 4] }, [1, -3]],
                        },
                    },
                },
            ]),
        };
        assert.strictEqual(new MultipleBucketsPipelineFactory(0).getOldConnectorBucketList(config), null);
    });
});
