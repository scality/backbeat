const assert = require('assert');

const { producerOptionsOf } =
    require('../../../extensions/s3BucketNotification/deliveryWorker/producer/platformaticMapping');
const tenant = require('../../utils/tenantKafka');

const { PORTS, PASSWORD, KEY, VALUE, SEND_TIMEOUT_MS } = tenant;

// The values of CompressionType that a destination record accepts.
const COMPRESSIONS = ['none', 'gzip', 'snappy', 'lz4', 'zstd'];

describe('s3 bucket notification Kafka client on a tenant broker', function suite() {
    this.timeout(60000);

    const fixture = new tenant.TenantFixture();

    before(async function setup() {
        await fixture.start(this);
    });

    beforeEach(() => fixture.reset());

    afterEach(() => fixture.cleanup());

    describe('auth types', () => {
        [
            {
                title: 'none',
                scram: false,
                broker: PORTS.admin,
                auth: () => ({ Type: 'none' }),
            },
            {
                title: 'sasl_plaintext with PLAIN',
                scram: false,
                broker: PORTS.saslPlain,
                auth: () => ({
                    Type: 'sasl_plaintext',
                    Sasl: { Mechanism: 'PLAIN', Username: 'plainuser', Password: 'plain-secret' },
                }),
            },
            {
                title: 'sasl_ssl with SCRAM-SHA-256',
                scram: true,
                broker: PORTS.saslSsl,
                auth: user => fixture.scramOver(user, PASSWORD, 'SCRAM-SHA-256'),
            },
            {
                title: 'sasl_ssl with PLAIN',
                scram: false,
                broker: PORTS.saslSsl,
                auth: () => ({
                    Type: 'sasl_ssl',
                    Sasl: { Mechanism: 'PLAIN', Username: 'plainuser', Password: 'plain-secret' },
                    Tls: { CaCertificate: fixture.certs.ca },
                }),
            },
            {
                title: 'mtls',
                scram: false,
                broker: PORTS.mtls,
                auth: () => ({
                    Type: 'mtls',
                    Tls: {
                        CaCertificate: fixture.certs.ca,
                        ClientCertificate: fixture.certs.clientCert,
                        ClientKey: fixture.certs.clientKey,
                    },
                }),
            },
        ].forEach(({ title, scram, broker, auth }) => {
            it(`should send with ${title} and read the key and the value back`, async () => {
                const { topic, user } = await fixture.prepare({
                    user: scram, mechanisms: ['SCRAM-SHA-256'],
                });
                const record = fixture.recordOf({ topic, port: broker, auth: auth(user) });
                const producer = fixture.producerOf(record);
                await producer.connect();
                await producer.send(KEY, VALUE);
                const messages = await tenant.readMessages(
                    producerOptionsOf(record, { sendTimeoutMs: SEND_TIMEOUT_MS }), topic, 1);
                assert.deepStrictEqual(messages, [{ key: KEY, value: VALUE.toString('utf8') }]);
            });
        });
    });

    it('should send with each compression of the record and read each message back', async () => {
        const { topic } = await fixture.prepare({ user: false });
        const expected = [];
        let options;
        for (const compression of COMPRESSIONS) {
            const record = fixture.recordOf({ topic, port: PORTS.admin, auth: { Type: 'none' }, compression });
            options = producerOptionsOf(record, { sendTimeoutMs: SEND_TIMEOUT_MS });
            const producer = fixture.producerOf(record);
            await producer.connect();
            await producer.send(`${KEY}-${compression}`, VALUE);
            expected.push({ key: `${KEY}-${compression}`, value: VALUE.toString('utf8') });
        }
        assert.deepStrictEqual(await tenant.readMessages(options, topic, expected.length), expected);
        // A consumer gets plain data, so the codec is read in the log of the broker.
        assert.deepStrictEqual(await tenant.storedCodecs(topic), COMPRESSIONS);
    });

    it('should give kind connect and a certificate code to a broker that the CA does not sign', async () => {
        const { topic, user } = await fixture.prepare({ user: false });
        const producer = fixture.producerOf(fixture.recordOf({
            topic,
            port: PORTS.saslSsl,
            auth: fixture.scramOver(user, PASSWORD, 'SCRAM-SHA-512', fixture.certs.otherCa),
        }));
        await assert.rejects(producer.connect(), err => {
            assert.strictEqual(err.kind, 'connect');
            assert.match(err.code, /^(UNABLE_TO_|SELF_SIGNED_|CERT_|DEPTH_ZERO_)/);
            return true;
        });
    });
});
