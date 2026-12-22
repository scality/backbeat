const assert = require('assert');
const net = require('net');
const util = require('util');

const { describeProducerContract, watch } = require('../../utils/notificationProducerContract');
const HoldingProxy = require('../../utils/holdingProxy');
const tenant = require('../../utils/tenantKafka');

const { PORTS, PASSWORD, KEY, VALUE, SEND_TIMEOUT_MS } = tenant;
// Longer than the 2 s that a login lives on the listener with a short login.
const REAUTH_WAIT_MS = 2500;

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

function freePort() {
    return new Promise((resolve, reject) => {
        const server = net.createServer();
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            const { port } = server.address();
            server.close(() => resolve(port));
        });
    });
}

describe('s3 bucket notification Kafka contract on a tenant broker', function suite() {
    this.timeout(60000);

    const fixture = new tenant.TenantFixture();
    let proxies = [];

    before(async function setup() {
        await fixture.start(this);
    });

    beforeEach(() => fixture.reset());

    afterEach(async () => {
        const stopping = proxies;
        proxies = [];
        await Promise.all(stopping.map(proxy => proxy.stop().catch(() => {})));
    });

    afterEach(() => fixture.cleanup());

    async function startProxy() {
        const proxy = new HoldingProxy({ port: PORTS.proxy, targetPort: PORTS.proxied });
        proxies.push(proxy);
        await proxy.start();
        return proxy;
    }

    function scenario(build) {
        return async () => {
            const producer = await build();
            return { producer, key: 'key', value: Buffer.from('value'), sendTimeoutMs: SEND_TIMEOUT_MS };
        };
    }

    // A producer whose connect also removes its user and waits until its login
    // has run out. The first send then has to log in again, and is refused.
    function expiredLogin(producer, user) {
        return {
            async connect() {
                await producer.connect();
                await tenant.removeUser(user);
                await sleep(REAUTH_WAIT_MS);
            },
            send: (key, value) => producer.send(key, value),
            inFlight: () => producer.inFlight(),
            close: () => producer.close(),
        };
    }

    describeProducerContract('tenant Kafka', {
        waitMs: sleep,
        scenarios: {
            ack: scenario(async () => {
                const { topic, user } = await fixture.prepare();
                return fixture.producerOf(fixture.recordOf({
                    topic, port: PORTS.saslSsl, auth: fixture.scramOver(user, PASSWORD),
                }));
            }),
            hang: scenario(async () => {
                const { topic } = await fixture.prepare({ user: false });
                const proxy = await startProxy();
                proxy.holdProduce();
                return fixture.producerOf(fixture.recordOf({ topic, port: PORTS.proxy, auth: { Type: 'none' } }));
            }),
            refusedLoginAtConnect: scenario(async () => {
                const { topic, user } = await fixture.prepare();
                return fixture.producerOf(fixture.recordOf({
                    topic, port: PORTS.saslSsl, auth: fixture.scramOver(user, `${PASSWORD}-wrong`),
                }));
            }),
            refusedLoginDuringSend: scenario(async () => {
                const { topic, user } = await fixture.prepare();
                const producer = fixture.producerOf(fixture.recordOf({
                    topic, port: PORTS.reauth, auth: fixture.scramOver(user, PASSWORD),
                }));
                return expiredLogin(producer, user);
            }),
            connectRefused: scenario(async () => {
                const { topic, user } = await fixture.prepare({ user: false });
                const port = await freePort();
                return fixture.producerOf(fixture.recordOf({
                    topic, port, auth: fixture.scramOver(user, PASSWORD),
                }));
            }),
            tooLarge: scenario(async () => {
                const { topic, user } = await fixture.prepare();
                const producer = fixture.producerOf(fixture.recordOf({
                    topic, port: PORTS.saslSsl, auth: fixture.scramOver(user, PASSWORD),
                }));
                return {
                    connect: () => producer.connect(),
                    send: key => producer.send(key, Buffer.alloc(200 * 1024, 'x')),
                    inFlight: () => producer.inFlight(),
                    close: () => producer.close(),
                };
            }),
            topicMissing: scenario(async () => {
                const { topic, user } = await fixture.prepare({ topic: false });
                return fixture.producerOf(fixture.recordOf({
                    topic, port: PORTS.saslSsl, auth: fixture.scramOver(user, PASSWORD),
                }));
            }),
            forbidden: scenario(async () => {
                const { topic, user } = await fixture.prepare();
                await fixture.allowDescribeOnly(user, topic);
                return fixture.producerOf(fixture.recordOf({
                    topic, port: PORTS.saslSsl, auth: fixture.scramOver(user, PASSWORD),
                }));
            }),
        },
    });

    it('should close in less than 500 ms while a connect hangs, with no warning', async () => {
        const { topic } = await fixture.prepare({ user: false });
        const proxy = await startProxy();
        proxy.holdAll();
        const producer = fixture.producerOf(fixture.recordOf({ topic, port: PORTS.proxy, auth: { Type: 'none' } }));
        const connecting = watch(producer.connect());
        await sleep(200);
        const start = Date.now();
        await producer.close();
        assert(Date.now() - start < 500, 'close must not wait for the connect');
        await sleep(50);
        assert(connecting.error, 'the connect must reject');
        assert.strictEqual(connecting.error.kind, 'closed');
        assert.strictEqual(fixture.log.warn.callCount, 0);
    });

    it('should keep the password out of logs and errors', async () => {
        const wrong = await fixture.prepare();
        const failures = [];
        const refused = fixture.producerOf(fixture.recordOf({
            topic: wrong.topic, port: PORTS.saslSsl, auth: fixture.scramOver(wrong.user, `${PASSWORD}-wrong`),
        }));
        failures.push(await refused.connect().catch(err => err));

        const live = await fixture.prepare();
        const expiring = expiredLogin(fixture.producerOf(fixture.recordOf({
            topic: live.topic, port: PORTS.reauth, auth: fixture.scramOver(live.user, PASSWORD),
        })), live.user);
        await expiring.connect();
        failures.push(await expiring.send(KEY, VALUE).catch(err => err));

        for (const err of failures) {
            assert(err instanceof Error, 'each login must fail');
            assert(!util.inspect(err, { depth: 6, showHidden: true }).includes(PASSWORD));
        }
        for (const level of ['trace', 'debug', 'info', 'warn', 'error']) {
            assert(!util.inspect(fixture.log[level].args, { depth: 6 }).includes(PASSWORD));
        }
    });
});
