const { CONFIG_OVERRIDES } = require('../../lib/config/configOverrides');

const constants = {
    extensionName: 'notification',
    nameFilter: {
        prefix: 'Prefix',
        suffix: 'Suffix',
    },
    bucketNotifConfigPropName: 'notificationConfiguration',
    zkConfigParentNode: 'config',
    arn: {
        partition: 'scality',
        service: 'bucketnotif',
    },
    authFilesFolder: 'ssl',
    supportedAuthTypes: ['kerberos'],
    deleteEvent: 's3:ObjectRemoved:Delete',
    eventMessageProperty: {
        dateTime: 'last-modified',
        eventType: 'originOp',
        region: 'dataStoreName',
        schemaVersion: 'md-model-version',
        size: 'content-length',
        versionId: 'versionId',
    },
    eventVersion: '1.0',
    eventSource: 'scality:s3',
    eventS3SchemaVersion: '1.0',
    supportedSaslProtocols: ['SASL_PLAINTEXT', 'SASL_SSL'],
    supportedScramMechanisms: ['SHA-256', 'SHA-512'],
    // where the switch of the legacy skip of tenant rules was set
    switchSources: {
        configFile: 'config file',
        overrides: CONFIG_OVERRIDES,
    },
};

module.exports = constants;
