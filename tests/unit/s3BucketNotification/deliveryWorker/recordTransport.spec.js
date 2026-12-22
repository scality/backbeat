const assert = require('assert');
const http = require('http');

const accessKeyId = 'AKIATESTACCESS';
const accountId = '123456789012';
const record = { Name: 'dest-a', Connection: { Brokers: ['b:9092'], Topic: 't' } };

describe('deliveryWorker RecordTransport', () => {
    let RecordTransport;
    let server;
    let requests;
    let onRequest;
    let transport;

    before(() => {
        ({ RecordTransport } =
            require('../../../../extensions/s3BucketNotification/deliveryWorker/recordTransport'));
    });

    beforeEach(async () => {
        requests = [];
        onRequest = (req, res) => {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ record }));
        };
        server = http.createServer((req, res) => {
            requests.push(req);
            onRequest(req, res);
        });
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
        transport = new RecordTransport({
            endpoint: `http://127.0.0.1:${server.address().port}`,
            credentials: { accessKeyId, secretAccessKey: 'secret' },
        });
    });

    afterEach(async () => {
        server.closeAllConnections();
        await new Promise(resolve => server.close(resolve));
    });

    it('should send one signed GET to the record route', async () => {
        const answer = await transport.getRecord({ accountId, name: 'a+b c@d=e,f' });

        assert.deepStrictEqual(answer.record, record);
        assert.strictEqual(requests.length, 1);
        const [request] = requests;
        assert.strictEqual(request.method, 'GET');
        const { pathname, searchParams } = new URL(request.url, 'http://localhost');
        assert.strictEqual(pathname, '/_/bnaas/destination');
        assert.strictEqual(searchParams.get('name'), 'a+b c@d=e,f');
        assert.strictEqual(searchParams.get('accountId'), accountId);
        const { authorization } = request.headers;
        assert(authorization.startsWith(`AWS4-HMAC-SHA256 Credential=${accessKeyId}/`), authorization);
        assert(authorization.includes('/s3/aws4_request'), authorization);
    });

    it('should make one attempt on a 503', async () => {
        onRequest = (req, res) => {
            res.writeHead(503, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ code: 'ServiceUnavailable' }));
        };

        await assert.rejects(
            transport.getRecord({ accountId, name: 'dest-a' }),
            err => err.$metadata?.httpStatusCode === 503,
        );

        assert.strictEqual(requests.length, 1);
    });

    it('should stop the request at the abort signal', async () => {
        let arrived;
        const seen = new Promise(resolveClose => {
            arrived = new Promise(resolveArrive => {
                onRequest = req => {
                    req.socket.on('close', resolveClose);
                    resolveArrive();
                };
            });
        });
        const controller = new AbortController();

        const pending = transport.getRecord({ accountId, name: 'dest-a' }, { abortSignal: controller.signal });
        const failed = pending.then(() => null, err => err);
        await arrived;
        controller.abort();

        const err = await failed;
        await seen;
        assert.strictEqual(err.name, 'AbortError');
    });
});
