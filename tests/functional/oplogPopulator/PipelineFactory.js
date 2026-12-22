const assert = require('assert');
const MongoClient = require('mongodb').MongoClient;
const { DbPrefixes, VersionId } = require('@scality/arsenal').versioning.VersioningConstants;

const testConfig = require('../../config.json');
const MultipleBucketsPipelineFactory = require('../../../extensions/oplogPopulator/pipeline/MultipleBucketsPipelineFactory');
const WildcardPipelineFactory = require('../../../extensions/oplogPopulator/pipeline/WildcardPipelineFactory');
const { transformKey } = require('../../../lib/util/entry');
const { extractBaseKey } = require('../../../lib/util/versioning');

const mongoUrl = `mongodb://${testConfig.queuePopulator.mongo.replicaSetHosts}/db?replicaSet=rs0`;
const client = new MongoClient(mongoUrl, {});
const db = client.db('metadata', { ignoreUndefined: true });

const THRESHOLD = 100;

describe('PipelineFactory', function () {
    this.timeout(30000);

    const collectionName = 'test-pipeline-stripping';
    let collection;
    let setStage;
    let addFieldsStage;

    before(async () => {
        await client.connect();
        collection = db.collection(collectionName);

        const factory = new MultipleBucketsPipelineFactory(THRESHOLD);
        const pipeline = factory.getPipeline(['test-bucket']);
        addFieldsStage = pipeline[1];
        setStage = pipeline[2];
    });

    afterEach(async () => {
        await collection.deleteMany({});
    });

    after(async () => {
        if (collection) {
            await collection.drop().catch(() => {});
        }
        await client.close();
    });

    it('should exclude the internal collections from the wildcard pipeline', async () => {
        const internal = ['__metastore', 'mpuShadowBucketfoo', '__日本'];
        const user = ['mpuShadowBucke', 'mpushadowbucketx', 'my__bucket', 'é__b', 'bucket'];
        const watchDb = client.db('pipelineExclusionTest');
        await watchDb.dropDatabase();
        const { operationTime } = await watchDb.command({ ping: 1 });
        const pipeline = new WildcardPipelineFactory(0).getPipeline();
        const stream = watchDb.watch(pipeline, { startAtOperationTime: operationTime });
        try {
            // the internal collections come first: any of them getting through
            // would take the place of a user collection
            for (const name of [...internal, ...user]) {
                await watchDb.collection(name).insertOne({ _id: 'key' });
            }
            const names = [];
            const deadline = Date.now() + 20000;
            while (names.length < user.length && Date.now() < deadline) {
                const event = await stream.tryNext();
                if (event) {
                    names.push(event.ns.coll);
                }
            }
            assert.deepStrictEqual(names, user);
        } finally {
            await stream.close();
            await watchDb.dropDatabase();
        }
    });

    describe('fullDocument path (insert/replace events)', () => {
        it('should preserve location when content-length is missing', async () => {
            const doc = { fullDocument: { value: { location: [{ key: 'a' }] } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.deepStrictEqual(results[0].fullDocument.value.location, [{ key: 'a' }]);
        });

        it('should preserve location when content-length is below threshold', async () => {
            const doc = { fullDocument: { value: { 'content-length': 50, 'location': [{ key: 'a' }] } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.deepStrictEqual(results[0].fullDocument.value.location, [{ key: 'a' }]);
        });

        it('should preserve location when content-length is zero', async () => {
            const doc = { fullDocument: { value: { 'content-length': 0, 'location': [{ key: 'a' }] } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.deepStrictEqual(results[0].fullDocument.value.location, [{ key: 'a' }]);
        });

        it('should strip location when content-length equals threshold', async () => {
            const doc = { fullDocument: { value: { 'content-length': THRESHOLD, 'location': [{ key: 'a' }] } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.strictEqual(results[0].fullDocument.value.location, undefined);
        });

        it('should strip location when content-length is above threshold', async () => {
            const doc = { fullDocument: { value: { 'content-length': 200, 'location': [{ key: 'a' }] } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.strictEqual(results[0].fullDocument.value.location, undefined);
        });

        it('should not add a fullDocument to update-shaped docs', async () => {
            const doc = { updateDescription: { updatedFields: { value: { 'content-length': 200 } } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert(!('fullDocument' in results[0]));
        });
    });

    describe('updateDescription path (update events)', () => {
        it('should preserve location when content-length is missing', async () => {
            const doc = { updateDescription: { updatedFields: { value: { location: [{ key: 'a' }] } } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.deepStrictEqual(results[0].updateDescription.updatedFields.value.location, [{ key: 'a' }]);
        });

        it('should preserve location when content-length is below threshold', async () => {
            const doc = {
                updateDescription: { updatedFields: { value: { 'content-length': 50, 'location': [{ key: 'a' }] } } },
            };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.deepStrictEqual(results[0].updateDescription.updatedFields.value.location, [{ key: 'a' }]);
        });

        it('should preserve location when content-length is zero', async () => {
            const doc = {
                updateDescription: { updatedFields: { value: { 'content-length': 0, 'location': [{ key: 'a' }] } } },
            };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.deepStrictEqual(results[0].updateDescription.updatedFields.value.location, [{ key: 'a' }]);
        });

        it('should strip location when content-length equals threshold', async () => {
            const value = { 'content-length': THRESHOLD, 'location': [{ key: 'a' }] };
            const doc = {
                updateDescription: { updatedFields: { value } },
            };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.strictEqual(results[0].updateDescription.updatedFields.value.location, undefined);
        });

        it('should strip location when content-length is above threshold', async () => {
            const doc = {
                updateDescription: { updatedFields: { value: { 'content-length': 200, 'location': [{ key: 'a' }] } } },
            };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert.strictEqual(results[0].updateDescription.updatedFields.value.location, undefined);
        });

        it('should not add an updateDescription to insert-shaped docs', async () => {
            const doc = { fullDocument: { value: { 'content-length': 200 } } };
            await collection.insertOne(doc);
            const results = await collection.aggregate([setStage]).toArray();
            assert.strictEqual(results.length, 1);
            assert(!('updateDescription' in results[0]));
        });

        it('should not add a value to the update of a single field', async () => {
            const changeDb = client.db('pipelineStrippingTest', { ignoreUndefined: true });
            await changeDb.dropDatabase();
            const { operationTime } = await changeDb.command({ ping: 1 });
            const pipeline = new MultipleBucketsPipelineFactory(THRESHOLD).getPipeline(['bucket']);
            const stream = changeDb.watch(pipeline, { startAtOperationTime: operationTime });
            try {
                const bucket = changeDb.collection('bucket');
                await bucket.insertOne({ _id: 'obj', value: { 'key': 'obj', 'content-length': 200 } });
                await bucket.updateOne({ _id: 'obj' }, { $set: { 'value.deleted': true } });
                const events = [];
                const deadline = Date.now() + 20000;
                while (events.length < 2 && Date.now() < deadline) {
                    const event = await stream.tryNext();
                    if (event) {
                        events.push(event);
                    }
                }
                assert.strictEqual(events.length, 2);
                assert.deepStrictEqual(events[1].updateDescription.updatedFields, { 'value.deleted': true });
                assert(!('fullDocument' in events[1]));
            } finally {
                await stream.close();
                await changeDb.dropDatabase();
            }
        });
    });

    describe('key synthesis ($addFields)', () => {
        [
            ['a master', 'my/object'],
            ['a version', `my/object${VersionId.Separator}version-id`],
            ['a v1 master', `${DbPrefixes.Master}my/object`],
            ['a v1 version', `${DbPrefixes.Version}my/object${VersionId.Separator}version-id`],
            ['a master with a multi-byte character across the prefix length', 'aé/object', 'aé/object'],
            ['a v1 master with a multi-byte character', `${DbPrefixes.Master}é/object`, 'é/object'],
        ].forEach(([desc, id, key = 'my/object']) => {
            it(`should derive the object key from the document key of ${desc}`, async () => {
                await collection.insertOne({ documentKey: { _id: id } });
                const results = await collection.aggregate([addFieldsStage]).toArray();
                assert.strictEqual(results[0].key, key);
            });
        });

        it('should derive the same key as the queue populators', async () => {
            const sep = VersionId.Separator;
            const ids = [
                'my/object',
                `my/object${sep}v1`,
                `${DbPrefixes.Master}my/object`,
                `${DbPrefixes.Version}my/object${sep}v1`,
                '日本.jpg',
                `${DbPrefixes.Version}日本.jpg${sep}v1`,
            ];
            await collection.insertMany(ids.map(id => ({ documentKey: { _id: id } })));
            const results = await collection.aggregate([addFieldsStage]).toArray();
            assert.strictEqual(results.length, ids.length);
            results.forEach(({ documentKey, key }) =>
                assert.strictEqual(key, extractBaseKey(transformKey(documentKey._id)), JSON.stringify(documentKey._id)),
            );
        });

        it('should give a null key for a non-string document key', async () => {
            await collection.insertOne({ documentKey: { _id: 12345 } });
            const results = await collection.aggregate([addFieldsStage]).toArray();
            assert.strictEqual(results[0].key, null);
        });
    });

    describe('key of the change stream events of an object', () => {
        const keyDb = client.db('pipelineKeyTest', { ignoreUndefined: true });
        const buckets = { 'key-bucket-v0': false, 'key-bucket-v1': true };
        // a multi-byte character in the first bytes must not fail the stream
        const names = ['my/object', '日本.jpg'];

        // metadata writes of a versioned put, then of a version deletion
        // that leaves a placeholder master (partial $set) behind
        async function writeObject(coll, v1, name) {
            const masterKey = `${v1 ? DbPrefixes.Master : ''}${name}`;
            const versionKey = `${v1 ? DbPrefixes.Version : ''}${name}${VersionId.Separator}v1`;
            await coll.insertOne({ _id: versionKey, value: { key: name, versionId: 'v1' } });
            await coll.updateOne(
                { _id: masterKey },
                { $set: { value: { key: name, versionId: 'v1' } } },
                { upsert: true },
            );
            await coll.updateOne({ _id: masterKey }, { $set: { 'value.isPHD': true, 'value.versionId': 'v1' } });
            await coll.deleteOne({ _id: versionKey });
            await coll.replaceOne({ _id: masterKey }, { value: { key: name } });
        }

        it('should give every event of an object its object key', async () => {
            await keyDb.dropDatabase();
            const { operationTime } = await keyDb.command({ ping: 1 });
            const pipeline = new MultipleBucketsPipelineFactory(0).getPipeline(Object.keys(buckets));
            const stream = keyDb.watch(pipeline, { startAtOperationTime: operationTime });
            try {
                for (const [bucket, v1] of Object.entries(buckets)) {
                    for (const name of names) {
                        await writeObject(keyDb.collection(bucket), v1, name);
                    }
                }
                const expected = Object.keys(buckets).length * names.length * 5;
                const events = [];
                const deadline = Date.now() + 20000;
                while (events.length < expected && Date.now() < deadline) {
                    const event = await stream.tryNext();
                    if (event) {
                        events.push(event);
                    }
                }
                assert.strictEqual(events.length, expected);
                events.forEach(event => {
                    const { _id: id } = event.documentKey;
                    const name = names.find(n => id.includes(n));
                    assert.strictEqual(event.key, name, `${event.operationType} of ${JSON.stringify(id)}`);
                });
            } finally {
                await stream.close();
                await keyDb.dropDatabase();
            }
        });
    });
});
