const assert = require('assert');

const { indexingConfigValidator } = require('../../../extensions/indexing/IndexingConfigValidator');
const indexing = require('../../../extensions/indexing');
const extensions = require('../../../extensions');

describe('indexing extension configuration ::', () => {
    it('should default the topic, the tag and the cache size', () => {
        const config = indexingConfigValidator({}, { kafka: { hosts: 'kafka:9092' } });
        assert.strictEqual(config.kafka.hosts, 'kafka:9092');
        assert.strictEqual(config.topic, 's3index.changes');
        assert.deepStrictEqual(config.tag, { key: 'indexing', value: 'enabled' });
        assert.strictEqual(config.bucketMetastore, '__metastore');
        assert(config.maxCachedBuckets > 0);
    });

    it('should take the Kafka bootstrap, topic and tag of the indexing stack', () => {
        const config = indexingConfigValidator(
            {},
            {
                kafka: { hosts: 'a:9092,b:9092', producerParams: { 'security.protocol': 'ssl' } },
                topic: 'other.changes',
                tag: { key: 'vector', value: 'on' },
            },
        );
        assert.strictEqual(config.topic, 'other.changes');
        assert.deepStrictEqual(config.tag, { key: 'vector', value: 'on' });
        assert.strictEqual(config.kafka.producerParams['security.protocol'], 'ssl');
    });

    it('should require the Kafka bootstrap', () => {
        assert.throws(() => indexingConfigValidator({}, {}), /kafka/);
        assert.throws(() => indexingConfigValidator({}, { kafka: {} }), /hosts/);
    });

    it('should refuse the producer settings backbeat owns', () => {
        assert.throws(() =>
            // eslint-disable-next-line camelcase
            indexingConfigValidator({}, { kafka: { hosts: 'h:9092', producerParams: { dr_cb: false } } }),
        );
    });

    it('should refuse settings that cannot work', () => {
        const kafka = { hosts: 'h:9092' };
        assert.throws(() => indexingConfigValidator({}, { kafka, maxCachedBuckets: 1.5 }), /integer/);
        assert.throws(
            () => indexingConfigValidator({}, { kafka, maxQueued: 100, sendBatchSize: 200 }),
            /sendBatchSize/,
        );
        assert.throws(() => indexingConfigValidator({}, { kafka, tag: { key: '' } }));
        assert.throws(() => indexingConfigValidator({}, { kafka, tagCacheTtlMs: -1 }));
    });

    it('should bound the holding list of events waiting for a tag read', () => {
        assert.strictEqual(indexingConfigValidator({}, { kafka: { hosts: 'h:9092' } }).maxHeld, 5000);
        assert.throws(() => indexingConfigValidator({}, { kafka: { hosts: 'h:9092' }, maxHeld: 0 }));
    });

    it('should compare the bucket metastore name in lower case, as the filter does', () => {
        const config = indexingConfigValidator({}, { kafka: { hosts: 'h:9092' }, bucketMetastore: '__MetaStore' });
        assert.strictEqual(config.bucketMetastore, '__metastore');
    });

    it('should be registered as the "indexing" extension', () => {
        assert.strictEqual(indexing.name, 'indexing');
        assert.strictEqual(extensions.indexing, indexing);
        assert.strictEqual(typeof indexing.configValidator, 'function');
        assert.strictEqual(indexing.queuePopulatorExtension().name, 'IndexingQueuePopulator');
    });
});
