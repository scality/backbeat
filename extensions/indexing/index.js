const { indexingConfigValidator } = require('./IndexingConfigValidator');

module.exports = {
    name: 'indexing',
    version: '1.0.0',
    configValidator: indexingConfigValidator,
    queuePopulatorExtension: () => require('./IndexingQueuePopulator'),
};
