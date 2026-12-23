const assert = require('assert');
const { MongoClient } = require('mongodb');
const { DbPrefixes, VersionId } = require('@scality/arsenal').versioning.VersioningConstants;

const testConfig = require('../../config.json');
const HashedPipelineFactory = require('../../../extensions/oplogPopulator/pipeline/HashedPipelineFactory');

const mongoUrl = `mongodb://${testConfig.queuePopulator.mongo.replicaSetHosts}/db?replicaSet=rs0`;

const nbConnectors = 3;
const buckets = [...Array(30).keys()].map(i => `hashed-bucket-${i}`);
const excluded = ['__metastore', 'mpuShadowBuckethashed-bucket-0'];

async function collect(streams, expected, timeoutMs) {
    const events = streams.map(() => []);
    const deadline = Date.now() + timeoutMs;
    while (events.flat().length < expected && Date.now() < deadline) {
        await Promise.all(
            streams.map(async (stream, index) => {
                const event = await stream.tryNext();
                if (event) {
                    events[index].push(event);
                }
            }),
        );
    }
    // let any unexpected event come through
    await Promise.all(
        streams.map(async (stream, index) => {
            let event = await stream.tryNext();
            while (event) {
                events[index].push(event);
                event = await stream.tryNext();
            }
        }),
    );
    return events;
}

describe('HashedPipelineFactory', function () {
    this.timeout(60000);

    const client = new MongoClient(mongoUrl, {});
    const db = client.db('hashedPipelineTest', { ignoreUndefined: true });
    let streams;

    before(async () => {
        await client.connect();
        await db.dropDatabase();
        const { operationTime } = await db.command({ ping: 1 });
        const factory = new HashedPipelineFactory(0);
        streams = [...Array(nbConnectors).keys()].map(index =>
            db.watch(factory.getPipeline({ nbConnectors, index }), { startAtOperationTime: operationTime }),
        );
    });

    after(async () => {
        await Promise.all(streams.map(stream => stream.close()));
        await db.dropDatabase();
        await client.close();
    });

    // checks that every event of an object went to the same connector, and
    // returns the connector index of each object
    function connectorOfObjects(events) {
        const connectorOf = new Map();
        events.forEach((connectorEvents, index) =>
            connectorEvents.forEach(event => {
                const object = `${event.ns.coll}/${event.key}`;
                assert.strictEqual(connectorOf.get(object) ?? index, index, `${object} spread over connectors`);
                connectorOf.set(object, index);
            }),
        );
        return connectorOf;
    }

    it('should route each object to exactly one connector, and only events with object metadata', async () => {
        for (const bucket of buckets) {
            await db.collection(bucket).insertOne({ _id: 'key', value: { key: 'key' } });
        }
        await db.collection(buckets[0]).updateOne({ _id: 'key' }, { $set: { value: { key: 'key2' } } });
        // deletion mark, then the delete itself
        await db.collection(buckets[0]).replaceOne({ _id: 'key' }, { value: { key: 'key2', deleted: 'token' } });
        await db.collection(buckets[0]).deleteOne({ _id: 'key' });
        // events without object metadata
        await db.collection(buckets[1]).updateOne({ _id: 'key' }, { $set: { 'value.isPHD': true } });
        await db.collection(buckets[1]).insertOne({ _id: 'placeholder', value: { isPHD: true } });
        for (const name of excluded) {
            await db.collection(name).insertOne({ _id: 'key', value: { key: 'key' } });
        }
        await db.createCollection('hashed-ddl');
        await db.collection('hashed-ddl').drop();

        const events = await collect(streams, buckets.length + 2, 30000);

        events.flat().forEach(event => {
            assert(!excluded.includes(event.ns.coll), `${event.ns.coll} should be excluded`);
            assert(
                ['insert', 'update', 'replace'].includes(event.operationType),
                `${event.operationType} event should be filtered`,
            );
        });
        assert.deepStrictEqual([...new Set(events.flat().map(event => event.ns.coll))].sort(), [...buckets].sort());
        assert.strictEqual(connectorOfObjects(events).size, buckets.length);
        assert.strictEqual(events.flat().length, buckets.length + 2);
        events.forEach((connectorEvents, index) =>
            assert(connectorEvents.length > 0, `connector ${index} got no object`),
        );
    });

    it('should exclude the internal collections', async () => {
        const internal = ['mpuShadowBucketfoo', '__日本', '__usersbucket'];
        const user = ['mpuShadowBucke', 'mpushadowbucketx', 'my__bucket', 'é__b', '日本語バケット'];
        for (const name of [...internal, ...user]) {
            await db.collection(name).insertOne({ _id: 'key', value: { key: 'key' } });
        }

        const names = (await collect(streams, user.length, 30000)).flat().map(event => event.ns.coll);

        assert.deepStrictEqual(names.sort(), [...user].sort());
    });

    it('should spread the objects of one bucket over all connectors', async () => {
        const coll = db.collection('hashed-hot-bucket');
        const nbObjects = 30;
        // metadata writes of a versioned put on a v1 bucket, then of a version
        // deletion that leaves a placeholder master (partial $set) behind,
        // dropped as it carries no object metadata
        for (let i = 0; i < nbObjects; i++) {
            const name = `object-${i}`;
            const masterKey = `${DbPrefixes.Master}${name}`;
            await coll.insertOne({ _id: `${DbPrefixes.Version}${name}${VersionId.Separator}v1`, value: { key: name } });
            await coll.updateOne({ _id: masterKey }, { $set: { value: { key: name } } }, { upsert: true });
            await coll.updateOne({ _id: masterKey }, { $set: { 'value.isPHD': true } });
        }

        const events = await collect(streams, nbObjects * 2, 30000);

        assert.strictEqual(events.flat().length, nbObjects * 2);
        assert.strictEqual(connectorOfObjects(events).size, nbObjects);
        events.forEach((connectorEvents, index) =>
            assert(connectorEvents.length > 0, `connector ${index} got no object`),
        );
    });
});
