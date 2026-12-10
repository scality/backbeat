const constants = {
    extensionName: 'indexing',
    // version of the JSON envelope written to the indexing topic
    envelopeVersion: 1,
    // value of the `source` field: the metadata log (oplog) of the store
    envelopeSource: 'oplog',
    sourceHeader: 's3index-source',
    defaultTopic: 's3index.changes',
    defaultTagKey: 'indexing',
    defaultTagValue: 'enabled',
    // librdkafka partitioner compatible with the Java producer: the same key
    // lands in the same partition whichever client writes it
    partitioner: 'murmur2_random',
    hints: {
        changed: 'changed',
        deleted: 'deleted',
    },
};

module.exports = constants;
