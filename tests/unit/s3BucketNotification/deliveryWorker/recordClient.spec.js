const assert = require('assert');
const sinon = require('sinon');

const { createFakeRecordTransport } = require('../../../utils/fakeRecordTransport');

const id = { accountId: '123456789012', name: 'dest-a' };
const record = { Name: 'dest-a', Connection: { Brokers: ['b:9092'], Topic: 't' } };
const secretRecord = { Auth: { Sasl: { Password: 'p4ss' } } };

// An error as the Smithy client of CloudServer raises it
function httpError(name, status, message = `message of ${name}`) {
    return Object.assign(new Error(message), {
        name,
        code: name,
        $metadata: { httpStatusCode: status },
    });
}

function networkError(code) {
    return Object.assign(new Error(`connect ${code}`), { code });
}

function createLog() {
    return {
        trace: sinon.stub(),
        debug: sinon.stub(),
        info: sinon.stub(),
        warn: sinon.stub(),
        error: sinon.stub(),
    };
}

describe('deliveryWorker RecordClient', () => {
    let RecordClient;
    let RecordFetchError;
    let clock;
    let log;

    before(() => {
        ({ RecordClient, RecordFetchError } =
            require('../../../../extensions/s3BucketNotification/deliveryWorker/recordClient'));
    });

    beforeEach(() => {
        sinon.restore();
        sinon.stub(Math, 'random').returns(0);
        clock = sinon.useFakeTimers();
        log = createLog();
    });

    afterEach(() => {
        sinon.restore();
    });

    // Runs the fetch on the fake clock, and gives the error or the result
    async function fetchFor(transport, ticksMs = 10000, args = id) {
        const client = new RecordClient({ transport, log });
        const settled = client.fetchRecord(args).then(
            result => ({ result }),
            error => ({ error }),
        );
        await clock.tickAsync(ticksMs);
        return settled;
    }

    it('should return the record', async () => {
        const transport = createFakeRecordTransport([{ record }]);

        const { result } = await fetchFor(transport, 10);

        assert.deepStrictEqual(result, { found: true, record });
        assert.strictEqual(transport.calls.length, 1);

        // The timer of the attempt aborts the signal when it fires, so a
        // timer that was not cleared shows here. Other timers of the process
        // can land on the fake clock, so the clock is not counted.
        await clock.tickAsync(10000);
        assert.strictEqual(transport.calls[0].abortSignal.aborted, false);
    });

    it('should report a missing destination at once', async () => {
        const transport = createFakeRecordTransport([{ error: httpError('NoSuchDestination', 404) }]);

        const { result } = await fetchFor(transport);

        assert.deepStrictEqual(result, { found: false });
        assert.strictEqual(transport.calls.length, 1);
    });

    [
        ['400 InvalidArgument', httpError('InvalidArgument', 400), 400],
        ['400 InvalidURI', httpError('InvalidURI', 400), 400],
        ['403 AccessDenied', httpError('AccessDenied', 403), 403],
        ['405 MethodNotAllowed', httpError('MethodNotAllowed', 405), 405],
        ['301 redirect', httpError('MovedPermanently', 301), 301],
        ['404 with another code', httpError('NoSuchKey', 404), 404],
    ].forEach(([title, error, httpCode]) => {
        it(`should refuse without a retry: ${title}`, async () => {
            const transport = createFakeRecordTransport([{ error }, { record }]);

            const { error: err, result } = await fetchFor(transport);

            assert.strictEqual(result, undefined);
            assert(err instanceof RecordFetchError);
            assert.strictEqual(err.kind, 'denied');
            assert.strictEqual(err.httpCode, httpCode);
            assert.strictEqual(err.attempts, 1);
            assert.strictEqual(transport.calls.length, 1);
        });
    });

    [
        ['500 InternalError', { error: httpError('InternalError', 500) }],
        ['503 ServiceUnavailable', { error: httpError('ServiceUnavailable', 503) }],
        ['408 RequestTimeout', { error: httpError('RequestTimeout', 408) }],
        ['429 TooManyRequests', { error: httpError('TooManyRequests', 429) }],
        ['refused connection', { error: networkError('ECONNREFUSED') }],
        ['DNS error', { error: networkError('ENOTFOUND') }],
        ['200 that the client cannot read', { error: httpError('SyntaxError', 200) }],
        ['200 with no record', { record: undefined }],
        ['200 with a record that is not an object', { record: 'text' }],
    ].forEach(([title, firstResult]) => {
        it(`should retry an unavailable answer: ${title}`, async () => {
            const transport = createFakeRecordTransport([firstResult, { record }]);

            const { result } = await fetchFor(transport);

            assert.deepStrictEqual(result, { found: true, record });
            assert.strictEqual(transport.calls.length, 2);
        });
    });

    it('should report a missing destination after a retry', async () => {
        const transport = createFakeRecordTransport([
            { error: httpError('ServiceUnavailable', 503) },
            { error: httpError('NoSuchDestination', 404) },
        ]);

        const { result } = await fetchFor(transport);

        assert.deepStrictEqual(result, { found: false });
        assert.strictEqual(transport.calls.length, 2);
    });

    it('should refuse after a retry', async () => {
        const transport = createFakeRecordTransport([
            { error: httpError('ServiceUnavailable', 503) },
            { error: httpError('AccessDenied', 403) },
            { record },
        ]);

        const { error: err } = await fetchFor(transport);

        assert(err instanceof RecordFetchError);
        assert.strictEqual(err.kind, 'denied');
        assert.strictEqual(err.httpCode, 403);
        assert.strictEqual(err.attempts, 2);
        assert.strictEqual(transport.calls.length, 2);
    });

    it('should give up after three attempts', async () => {
        const failure = { error: httpError('ServiceUnavailable', 503) };
        const transport = createFakeRecordTransport([failure, failure, failure, { record }]);

        const { error: err } = await fetchFor(transport);

        assert(err instanceof RecordFetchError);
        assert.strictEqual(err.kind, 'unavailable');
        assert.strictEqual(err.httpCode, 503);
        assert.strictEqual(err.code, 'ServiceUnavailable');
        assert.strictEqual(err.attempts, 3);
        assert.deepStrictEqual(transport.calls.map(call => call.at), [0, 1000, 3000]);

        const lines = log.error.getCalls().filter(call => call.args[0] === 'could not fetch the destination record');
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], {
            method: 'RecordClient.fetchRecord',
            accountId: id.accountId,
            name: id.name,
            kind: 'unavailable',
            httpCode: 503,
            code: 'ServiceUnavailable',
            attempts: 3,
        });
    });

    it('should name an attempt that took too long', async () => {
        const transport = createFakeRecordTransport(['never', 'never', 'never']);

        const { error: err } = await fetchFor(transport);

        assert(err instanceof RecordFetchError);
        assert.strictEqual(err.kind, 'unavailable');
        assert.strictEqual(err.code, 'AttemptTimeout');
        assert.strictEqual(err.httpCode, null);
        assert.strictEqual(err.attempts, 3);
    });

    it('should name a timeout even when the transport rejects at the abort', async () => {
        const transport = createFakeRecordTransport(['abortable', 'abortable', 'abortable']);

        const { error: err } = await fetchFor(transport);

        assert.strictEqual(err.code, 'AttemptTimeout');
        assert.strictEqual(err.attempts, 3);
    });

    it('should hold only its own fields after a reset connection', async () => {
        const failure = { error: networkError('ECONNRESET') };
        const transport = createFakeRecordTransport([failure, failure, failure]);

        const { error: err } = await fetchFor(transport);

        assert.deepStrictEqual(Object.keys(err).sort(), ['attempts', 'code', 'httpCode', 'kind', 'name']);
        assert.strictEqual(err.code, 'ECONNRESET');
    });

    [
        ['an object', { token: 'abc' }],
        ['a text with spaces', 'Password is p4ss'],
        ['a secret-shaped text', 'AKIA/secret+key=='],
        ['a long text', 'A'.repeat(65)],
    ].forEach(([desc, bad]) => {
        it(`should replace a client code that is ${desc} by a constant label`, async () => {
            const failure = { error: Object.assign(new Error('refused'), { code: bad }) };
            const transport = createFakeRecordTransport([failure, failure, failure]);

            const { error: err } = await fetchFor(transport);

            assert.strictEqual(err.code, 'Error');
            const lines = log.error.getCalls()
                .filter(call => call.args[0] === 'could not fetch the destination record');
            assert.strictEqual(lines[0].args[1].code, 'Error');
        });
    });

    it('should replace an unsafe error name when the code is absent', async () => {
        const unsafe = Object.assign(new Error('refused'), { name: 'Bad name p4ss' });
        const transport = createFakeRecordTransport([{ error: unsafe }, { error: unsafe }, { error: unsafe }]);

        const { error: err } = await fetchFor(transport);

        assert.strictEqual(err.code, 'Error');
    });

    it('should end an attempt that ignores the abort signal', async () => {
        const transport = createFakeRecordTransport(['manual', { record }]);

        const { result } = await fetchFor(transport, 3000);

        assert.deepStrictEqual(result, { found: true, record });
        assert.deepStrictEqual(transport.calls.map(call => call.at), [0, 3000]);
        assert.strictEqual(transport.calls[0].abortSignal.aborted, true);

        // The first attempt answers after it was given up: nothing changes
        transport.manual[0].resolve({ record: { Name: 'late' } });
        await clock.tickAsync(5000);
        assert.strictEqual(transport.calls.length, 2);
    });

    it('should drop the error of an attempt that was given up', async () => {
        const transport = createFakeRecordTransport(['manual', { record }]);
        const unhandled = sinon.stub();
        process.on('unhandledRejection', unhandled);

        try {
            const { result } = await fetchFor(transport, 3000);
            transport.manual[0].reject(httpError('InternalError', 500));
            await clock.tickAsync(1000);

            assert.deepStrictEqual(result, { found: true, record });
            assert.strictEqual(unhandled.called, false);
        } finally {
            process.removeListener('unhandledRejection', unhandled);
        }
    });

    it('should pass the raw name to the transport', async () => {
        const transport = createFakeRecordTransport([{ record }]);
        const args = { accountId: id.accountId, name: 'a+b c@d=e,f' };

        await fetchFor(transport, 10, args);

        assert.deepStrictEqual(transport.calls[0].args, args);
    });

    describe('record secrets', () => {
        function everything(err) {
            return JSON.stringify({
                logs: [log.trace, log.debug, log.info, log.warn, log.error].map(stub => stub.args),
                own: Object.getOwnPropertyNames(err).map(key => [key, String(err[key])]),
                stack: err.stack,
            });
        }

        it('should keep the record out of the logs of a found record', async () => {
            const transport = createFakeRecordTransport([{ record: secretRecord }]);

            const { result } = await fetchFor(transport, 10);

            assert.deepStrictEqual(result, { found: true, record: secretRecord });
            assert(!everything({}).includes('p4ss'));
        });

        it('should keep the record out of logs and errors of a denied fetch', async () => {
            const error = httpError('AccessDenied', 403, 'p4ss');
            error.$response = { body: JSON.stringify(secretRecord) };
            const transport = createFakeRecordTransport([{ error }]);

            const { error: err } = await fetchFor(transport);

            assert(err instanceof RecordFetchError);
            assert(!everything(err).includes('p4ss'));
        });

        it('should keep the record out of logs and errors of an unreadable answer', async () => {
            const unreadable = [
                { error: httpError('SyntaxError', 200, 'Unexpected token p4ss in JSON') },
                { record: 'p4ss' },
                { record: ['p4ss'] },
            ];

            for (const answer of unreadable) {
                log = createLog();
                const transport = createFakeRecordTransport([answer, answer, answer]);

                const { error: err } = await fetchFor(transport);

                assert(err instanceof RecordFetchError);
                assert.strictEqual(err.kind, 'unavailable');
                assert(!everything(err).includes('p4ss'));
            }
        });
    });
});
