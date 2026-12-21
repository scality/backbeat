const assert = require('assert');

const { notificationConfigValidator } = require('../../../extensions/notification/NotificationConfigValidator');

const defaultExtConfig = {
    topic: 'topic',
    monitorNotificationFailures: true,
    notificationFailedTopic: 'failed-topic',
    queueProcessor: {
        groupId: 'groupId',
        concurrency: 1000,
    },
    destinations: [],
    probeServer: {
        bindAddress: 'localhost',
        port: 8000,
    },
};

describe('NotificationConfigValidator ::', () => {
    const testCases = [
        {
            valid: false,
            description: 'requiredAcks specified for a non-kafka destination',
            destinationConfig: {
                resource: 'resource',
                type: 'other',
                host: 'host',
                port: 8000,
                topic: 'topic',
                requiredAcks: 1,
            }
        },
        {
            valid: false,
            description: 'compressionType specified for a non-kafka destination',
            destinationConfig: {
                resource: 'resource',
                type: 'other',
                host: 'host',
                port: 8000,
                topic: 'topic',
                compressionType: 'none',
            },
        },
        {
            valid: true,
            description: 'requiredAcks and compressionType specified for a kafka destination',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                requiredAcks: 1,
                compressionType: 'none',
            },
        },
        {
            valid: true,
            description: 'kerberos auth',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'kerberos',
                    protocol: 'SASL_PLAINTEXT',
                    keytab: 'path/to/keytab',
                    principal: 'my-principal',
                    serviceName: 'kafka',
                }
            },
        },
        {
            valid: false,
            description: 'kerberos auth no protocol',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'kerberos',
                    keytab: 'path/to/keytab',
                    principal: 'my-principal',
                    serviceName: 'kafka',
                }
            },
        },
        {
            valid: false,
            description: 'kerberos auth invalid protocol',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'kerberos',
                    protocol: 'INVALID_PROTOCOL',
                    keytab: 'path/to/keytab',
                    principal: 'my-principal',
                    serviceName: 'kafka',
                }
            },
        },
        {
            valid: false,
            description: 'kerberos auth no keytab',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'kerberos',
                    protocol: 'SASL_PLAINTEXT',
                    principal: 'my-principal',
                    serviceName: 'kafka',
                }
            },
        },
        {
            valid: false,
            description: 'kerberos auth no principal',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'kerberos',
                    protocol: 'SASL_PLAINTEXT',
                    keytab: 'path/to/keytab',
                    serviceName: 'kafka',
                }
            },
        },
        {
            valid: false,
            description: 'kerberos auth no serviceName',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'kerberos',
                    protocol: 'SASL_PLAINTEXT',
                    keytab: 'path/to/keytab',
                    principal: 'my-principal',
                }
            },
        },
        {
            valid: true,
            description: 'basic auth credentialsFile',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                    credentialsFile: 'path/to/credentials',
                }
            },
        },
        {
            valid: true,
            description: 'basic auth username/password',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                    username: 'foo',
                    password: 'bar',
                }
            },
        },
        {
            valid: false,
            description: 'basic auth missing credentials',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                }
            },
        },
        {
            valid: false,
            description: 'basic auth empty password',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                    username: 'foo',
                    password: '',
                }
            },
        },
        {
            valid: false,
            description: 'basic auth unset username',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                    password: 'bar',
                }
            },
        },
        {
            valid: false,
            description: 'basic auth inline credentials and credentials file',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                    credentialsFile: 'credentials.json',
                    username: 'testuser',
                    password: 'testpassword',
                }
            },
        },
        {
            valid: false,
            description: 'basic auth empty credentials file',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'basic',
                    protocol: 'SASL_PLAINTEXT',
                    credentialsFile: '',
                }
            },
        },
        // SCRAM auth
        {
            valid: true,
            description: 'scram auth credentialsFile',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_SSL',
                    mechanism: 'SHA-256',
                    credentialsFile: 'path/to/credentials',
                }
            },
        },
        {
            valid: true,
            description: 'scram auth username/password',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-512',
                    username: 'foo',
                    password: 'bar',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth missing credentials',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-256',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth empty password',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-256',
                    username: 'foo',
                    password: '',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth unset username',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-256',
                    password: 'bar',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth inline credentials and credentials file',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-256',
                    credentialsFile: 'credentials.json',
                    username: 'testuser',
                    password: 'testpassword',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth empty credentialsFile',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-256',
                    credentialsFile: '',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth missing mechanism',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    username: 'foo',
                    password: 'bar',
                }
            },
        },
        {
            valid: false,
            description: 'scram auth invalid mechanism',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    type: 'scram',
                    protocol: 'SASL_PLAINTEXT',
                    mechanism: 'SHA-1',
                    username: 'foo',
                    password: 'bar',
                }
            },
        },
        {
            valid: true,
            description: 'empty auth',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {},
            },
        },
        {
            valid: true,
            description: 'ssl only',
            destinationConfig: {
                resource: 'resource',
                type: 'kafka',
                host: 'host',
                port: 8000,
                topic: 'topic',
                auth: {
                    ssl: true,
                    ca: 'path/to/ca',
                    client: 'path/to/client',
                    key: 'path/to/key',
                    keyPassword: 'key-password',
                },
            },
        },
    ];

    testCases.forEach(testCase =>
        it(`[${testCase.valid ? 'VALID' : 'INVALID'}] ${testCase.description}`, () => {
            const extConfig = {
                ...defaultExtConfig,
                destinations: [testCase.destinationConfig],
            };
            const tester = testCase.valid ? assert.doesNotThrow : assert.throws;
            tester(() => notificationConfigValidator(null, extConfig));
        })
    );
});

describe('NotificationConfigValidator skipTenantRules ::', () => {
    const envNames = [
        'EXTENSIONS_NOTIFICATION_SKIP_TENANT_RULES',
        'BACKBEAT_CONFIG_OVERRIDES',
    ];
    let savedEnv;

    beforeEach(() => {
        savedEnv = {};
        envNames.forEach(name => {
            savedEnv[name] = process.env[name];
            delete process.env[name];
        });
    });

    afterEach(() => {
        envNames.forEach(name => {
            if (savedEnv[name] === undefined) {
                delete process.env[name];
            } else {
                process.env[name] = savedEnv[name];
            }
        });
    });

    it('should default the switch to off', () => {
        const result = notificationConfigValidator(null, defaultExtConfig);
        assert.strictEqual(result.skipTenantRules, false);
    });

    it('should accept the switch on', () => {
        const result = notificationConfigValidator(null, {
            ...defaultExtConfig,
            skipTenantRules: true,
        });
        assert.strictEqual(result.skipTenantRules, true);
    });

    it('should reject an unknown key of the block', () => {
        assert.throws(() => notificationConfigValidator(null, {
            ...defaultExtConfig,
            skipTenantRule: true,
        }), /"skipTenantRule" is not allowed/);
    });
});
