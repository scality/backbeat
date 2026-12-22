const assert = require('assert');

const SEND_TIMEOUT_MS = 2000;
const PEM = '-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----\n';
const CLIENT_KEY = '-----BEGIN PRIVATE KEY-----\nxyz\n-----END PRIVATE KEY-----\n';

function recordOf(auth, connection) {
    return {
        Name: 'dest-a',
        Type: 'kafka',
        Connection: Object.assign({
            Brokers: ['kafka.example.com:9092', '[2001:db8::1]:9092'],
            Topic: 'events',
            RequiredAcks: -1,
            CompressionType: 'none',
        }, connection),
        Auth: auth,
    };
}

// The real classes of the library, so that the tests follow its error trees.
// Loaded when the tests run, so that a missing package fails these tests only.
let lib;

function protocolError(id) {
    return new lib.ProtocolError(id);
}

function socketError(code) {
    return Object.assign(new Error('socket failure'), { code });
}

function failedConnection(cause) {
    return new lib.NetworkError('Connection to <addr> failed', { cause });
}

function many(errors) {
    return new lib.MultipleErrors('Producing messages failed', errors);
}

// A refused login as a broker gives it: five levels from the top.
function refusedLoginTree() {
    // API 36 is the login step, error 58 the refusal.
    const response = new lib.ResponseError(36, 2, { '/': [58, 'refused'] }, {});
    const login = new lib.AuthenticationError('Authentication failed', { cause: response });
    return many([new lib.NetworkError('Connection to <addr> failed', { cause: login })]);
}

describe('platformaticMapping', () => {
    let producerOptionsOf;
    let kindOf;

    before(() => {
        // eslint-disable-next-line import/no-unresolved
        lib = require('@platformatic/kafka');
        ({ producerOptionsOf, kindOf } = require(
            '../../../../../extensions/s3BucketNotification/deliveryWorker/producer/platformaticMapping'));
    });

    describe('producerOptionsOf', () => {
        const sasl = mechanism => ({ Mechanism: mechanism, Username: 'user-a', Password: 'p4ss' });

        [
            {
                title: 'no login and no TLS for the type none',
                auth: { Type: 'none' },
                expected: {},
            },
            {
                title: 'a PLAIN login without TLS for sasl_plaintext',
                auth: { Type: 'sasl_plaintext', Sasl: sasl('PLAIN') },
                expected: { sasl: { mechanism: 'PLAIN', username: 'user-a', password: 'p4ss' } },
            },
            {
                title: 'a SCRAM login and the CA for sasl_ssl',
                auth: { Type: 'sasl_ssl', Sasl: sasl('SCRAM-SHA-256'), Tls: { CaCertificate: PEM } },
                expected: {
                    sasl: { mechanism: 'SCRAM-SHA-256', username: 'user-a', password: 'p4ss' },
                    tls: { ca: PEM },
                },
            },
            {
                title: 'the system CAs for sasl_ssl without a Tls block',
                auth: { Type: 'sasl_ssl', Sasl: sasl('SCRAM-SHA-512') },
                expected: {
                    sasl: { mechanism: 'SCRAM-SHA-512', username: 'user-a', password: 'p4ss' },
                    tls: {},
                },
            },
            {
                title: 'the client certificate, its key, the CA and the passphrase for mtls',
                auth: {
                    Type: 'mtls',
                    Tls: {
                        CaCertificate: PEM,
                        ClientCertificate: PEM,
                        ClientKey: CLIENT_KEY,
                        ClientKeyPassword: 'key-pass',
                    },
                },
                expected: { tls: { cert: PEM, key: CLIENT_KEY, ca: PEM, passphrase: 'key-pass' } },
            },
            {
                title: 'the client certificate and its key only for mtls without a CA',
                auth: { Type: 'mtls', Tls: { ClientCertificate: PEM, ClientKey: CLIENT_KEY } },
                expected: { tls: { cert: PEM, key: CLIENT_KEY } },
            },
        ].forEach(({ title, auth, expected }) => {
            it(`should map ${title}`, () => {
                const options = producerOptionsOf(recordOf(auth), { sendTimeoutMs: SEND_TIMEOUT_MS });
                assert.deepStrictEqual(options.sasl, expected.sasl);
                assert.deepStrictEqual(options.tls, expected.tls);
                assert.deepStrictEqual(options.bootstrapBrokers, ['kafka.example.com:9092', '[2001:db8::1]:9092']);
                assert.strictEqual(options.clientId, 'backbeat-s3-bucket-notification');
            });
        });

        [
            { title: 'GSSAPI', auth: { Type: 'sasl_plaintext', Sasl: sasl('GSSAPI') } },
            { title: 'OAUTHBEARER', auth: { Type: 'sasl_ssl', Sasl: sasl('OAUTHBEARER') } },
            { title: 'an unknown type', auth: { Type: 'kerberos', Sasl: sasl('PLAIN') } },
        ].forEach(({ title, auth }) => {
            it(`should refuse ${title} with a text that holds no value of the record`, () => {
                const record = recordOf(auth);
                assert.throws(() => producerOptionsOf(record, { sendTimeoutMs: SEND_TIMEOUT_MS }), err => {
                    assert(err instanceof Error);
                    for (const value of ['p4ss', 'user-a', 'kafka.example.com', 'events']) {
                        assert(!err.message.includes(value), `the message must not hold ${value}`);
                    }
                    return true;
                });
            });
        });

        [
            { sendTimeoutMs: 10000, requestTimeout: 10000 },
            { sendTimeoutMs: 30000, requestTimeout: 30000 },
        ].forEach(({ sendTimeoutMs, requestTimeout }) => {
            it(`should set the safety options for a send timeout of ${sendTimeoutMs} ms`, () => {
                const options = producerOptionsOf(recordOf({ Type: 'none' }), { sendTimeoutMs });
                assert.strictEqual(options.sendTimeout, sendTimeoutMs);
                assert.strictEqual(options.requestTimeout, requestTimeout);
                assert.strictEqual(options.timeout, requestTimeout);
                assert.strictEqual(options.connectTimeout, 10000);
                assert.strictEqual(options.retries, 0);
                assert.strictEqual(options.idempotent, false);
                assert.strictEqual(options.autocreateTopics, false);
                assert.strictEqual(options.repeatOnStaleMetadata, true);
                assert.strictEqual(options.maxResponseBytes, 1024 * 1024);
            });
        });

        it('should refuse mtls with no certificate, with no value of the record in the text', () => {
            const record = recordOf({ Type: 'mtls', Tls: { CaCertificate: PEM } });
            assert.throws(() => producerOptionsOf(record, { sendTimeoutMs: SEND_TIMEOUT_MS }),
                err => !err.message.includes('BEGIN'));
        });

        it('should keep the request timeout at 10 s when the send timeout is shorter', () => {
            const options = producerOptionsOf(recordOf({ Type: 'none' }), { sendTimeoutMs: 2000 });
            assert.strictEqual(options.sendTimeout, 2000);
            assert.strictEqual(options.requestTimeout, 10000);
            assert.strictEqual(options.timeout, 10000);
        });
    });

    describe('kindOf', () => {
        [
            {
                label: 'a refused login in a response',
                err: () => many([protocolError('SASL_AUTHENTICATION_FAILED')]),
                kind: 'auth',
                code: 'SASL_AUTHENTICATION_FAILED',
            },
            {
                label: 'an unsupported login mechanism',
                err: () => protocolError('UNSUPPORTED_SASL_MECHANISM'),
                kind: 'auth',
                code: 'UNSUPPORTED_SASL_MECHANISM',
            },
            {
                label: 'a topic that the login may not use',
                err: () => many([protocolError('TOPIC_AUTHORIZATION_FAILED')]),
                kind: 'authz',
                code: 'TOPIC_AUTHORIZATION_FAILED',
            },
            {
                label: 'a message that is too large',
                err: () => many([protocolError('MESSAGE_TOO_LARGE')]),
                kind: 'too_large',
                code: 'MESSAGE_TOO_LARGE',
            },
            {
                label: 'a topic that does not exist',
                err: () => many([protocolError('UNKNOWN_TOPIC_OR_PARTITION')]),
                kind: 'topic_missing',
                code: 'UNKNOWN_TOPIC_OR_PARTITION',
            },
            {
                label: 'a library timeout',
                err: () => new lib.TimeoutError('Request timed out'),
                kind: 'timeout',
                code: 'PLT_KFK_TIMEOUT',
            },
            {
                label: 'a request timed out by the broker',
                err: () => many([protocolError('REQUEST_TIMED_OUT')]),
                kind: 'timeout',
                code: 'REQUEST_TIMED_OUT',
            },
            {
                label: 'a login refused with no answer',
                err: () => new lib.AuthenticationError('Authentication failed'),
                kind: 'auth',
                code: 'PLT_KFK_AUTHENTICATION',
            },
            {
                label: 'a connection lost during a send',
                err: () => many([new lib.NetworkError('Connection closed')]),
                kind: 'retriable',
                code: 'PLT_KFK_NETWORK',
            },
            {
                label: 'a connection that could not be made',
                err: () => failedConnection(socketError('ECONNREFUSED')),
                kind: 'connect',
                code: 'ECONNREFUSED',
            },
            {
                label: 'a protocol error that can be retried',
                err: () => many([protocolError('LEADER_NOT_AVAILABLE')]),
                kind: 'retriable',
                code: 'LEADER_NOT_AVAILABLE',
            },
            {
                label: 'a refused login as the broker gives it, five levels deep',
                err: refusedLoginTree,
                kind: 'auth',
                code: 'SASL_AUTHENTICATION_FAILED',
            },
            {
                label: 'a refused login and a timeout in one tree',
                err: () => many([new lib.TimeoutError('slow'), protocolError('SASL_AUTHENTICATION_FAILED')]),
                kind: 'auth',
                code: 'SASL_AUTHENTICATION_FAILED',
            },
            {
                label: 'a library user error',
                err: () => new lib.UserError('bad option'),
                kind: 'unknown',
                code: undefined,
            },
            {
                label: 'a plain error',
                err: () => new Error('anything'),
                kind: 'unknown',
                code: undefined,
            },
        ].forEach(({ label, err, kind, code }) => {
            it(`should give kind ${kind} to ${label}`, () => {
                assert.deepStrictEqual(kindOf(err()), { kind, code });
            });
        });

        it('should give kind unknown to a value that is not an error', () => {
            assert.deepStrictEqual(kindOf(null), { kind: 'unknown', code: undefined });
            assert.deepStrictEqual(kindOf('text'), { kind: 'unknown', code: undefined });
        });

        it('should give a login that timed out the kind timeout', () => {
            const timeout = new lib.AuthenticationError('login', { cause: new lib.TimeoutError('slow') });
            assert.strictEqual(kindOf(timeout).kind, 'timeout');
        });

        it('should find a refusal before a transport cause', () => {
            const refused = new lib.AuthenticationError('login', {
                cause: protocolError('SASL_AUTHENTICATION_FAILED'),
            });
            assert.strictEqual(kindOf(refused).kind, 'auth');

            const wrapped = new lib.NetworkError('Connection to <addr> failed', {
                cause: new lib.AuthenticationError('login'),
            });
            assert.strictEqual(kindOf(wrapped).kind, 'auth');

            const handshake = new lib.NetworkError('Connection to <addr> failed', {
                cause: new lib.UserError('TLS handshake closed'),
            });
            assert.strictEqual(kindOf(handshake).kind, 'connect');
        });

        it('should tell a failed attempt from a lost connection', () => {
            // A reset while a new connection is made is a failed attempt.
            assert.deepStrictEqual(kindOf(failedConnection(socketError('ECONNRESET'))),
                { kind: 'connect', code: 'ECONNRESET' });
            // A login that lost its connection is a lost connection.
            const lostLogin = new lib.AuthenticationError('login', {
                cause: new lib.NetworkError('Connection closed'),
            });
            assert.strictEqual(kindOf(lostLogin).kind, 'retriable');
        });

        it('should take the code from the failure that gives the kind', () => {
            const refused = () => failedConnection(socketError('ECONNREFUSED'));
            const timeout = () => new lib.TimeoutError('slow');
            // The kind and the code of one tree come from one failure, in
            // whichever order its failures are listed.
            assert.deepStrictEqual(kindOf(many([timeout(), refused()])),
                { kind: 'timeout', code: 'PLT_KFK_TIMEOUT' });
            assert.deepStrictEqual(kindOf(many([refused(), timeout()])),
                { kind: 'timeout', code: 'PLT_KFK_TIMEOUT' });
            // A lost connection has no socket code of its own, so the code
            // of a failed attempt next to it is not its code.
            const lost = new lib.NetworkError('Connection closed');
            assert.deepStrictEqual(kindOf(many([lost, socketError('ECONNREFUSED')])),
                { kind: 'retriable', code: 'PLT_KFK_NETWORK' });
            assert.deepStrictEqual(kindOf(many([socketError('ECONNREFUSED'), lost])),
                { kind: 'retriable', code: 'PLT_KFK_NETWORK' });
        });

        it('should take the code of a failure below the one that gives the kind', () => {
            const tls = socketError('ERR_SSL_WRONG_VERSION_NUMBER');
            // The code is two levels below the failure that gives the kind.
            const deep = new lib.NetworkError('Connection to <addr> failed', {
                cause: new lib.UserError('TLS handshake closed', { cause: tls }),
            });
            assert.deepStrictEqual(kindOf(deep), { kind: 'connect', code: 'ERR_SSL_WRONG_VERSION_NUMBER' });
            // Another code beside it, earlier in the tree, does not win.
            assert.deepStrictEqual(kindOf(many([socketError('ECONNRESET'), deep])),
                { kind: 'connect', code: 'ERR_SSL_WRONG_VERSION_NUMBER' });
        });

        it('should give no code when no failure gives a kind', () => {
            assert.deepStrictEqual(kindOf(many([socketError('ECONNREFUSED')])),
                { kind: 'unknown', code: undefined });
            assert.deepStrictEqual(kindOf(many([new lib.UserError('bad option'), socketError('ENOTFOUND')])),
                { kind: 'unknown', code: undefined });
        });

        it('should keep only allowlisted codes', () => {
            const secret = Object.assign(new Error('p4ss'), { code: 'p4ss' });
            const objectCode = Object.assign(new Error('x'), { code: { password: 'p4ss' } });
            const weird = socketError('EWEIRD');
            for (const cause of [secret, objectCode, weird]) {
                assert.deepStrictEqual(kindOf(failedConnection(cause)), { kind: 'connect', code: 'PLT_KFK_NETWORK' });
            }
            const tls = socketError('ERR_SSL_WRONG_VERSION_NUMBER');
            assert.deepStrictEqual(kindOf(failedConnection(tls)),
                { kind: 'connect', code: 'ERR_SSL_WRONG_VERSION_NUMBER' });
            ['DEPTH_ZERO_SELF_SIGNED_CERT', 'UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'CERT_HAS_EXPIRED',
                'ERR_TLS_CERT_ALTNAME_INVALID', 'ERR_OSSL_BAD_DECRYPT', 'EAI_AGAIN', 'EPIPE'].forEach(code => {
                assert.strictEqual(kindOf(failedConnection(socketError(code))).code, code);
            });
        });

        it('should stop at a cycle and at depth 6', () => {
            const loop = new lib.NetworkError('Connection to <addr> failed');
            loop.cause = loop;
            assert.strictEqual(kindOf(loop).kind, 'connect');

            // The root is level 0, so the deepest level that is read is 6.
            const wrapped = levels => {
                let tree = new lib.AuthenticationError('login');
                for (let i = 0; i < levels; i++) {
                    tree = new lib.MultipleErrors('wrapped', [tree]);
                }
                return tree;
            };
            assert.strictEqual(kindOf(wrapped(6)).kind, 'auth');
            assert.strictEqual(kindOf(wrapped(7)).kind, 'unknown');
        });
    });
});
