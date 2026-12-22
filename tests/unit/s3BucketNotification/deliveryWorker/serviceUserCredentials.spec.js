const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const sinon = require('sinon');

describe('deliveryWorker loadServiceUserCredentials', () => {
    let loadServiceUserCredentials;
    let dir;
    let log;

    before(() => {
        ({ loadServiceUserCredentials } =
            require('../../../../extensions/s3BucketNotification/deliveryWorker/serviceUserCredentials'));
    });

    beforeEach(() => {
        dir = fs.mkdtempSync(path.join(os.tmpdir(), 'service-user-'));
        log = { error: sinon.stub() };
    });

    afterEach(() => {
        fs.rmSync(dir, { recursive: true, force: true });
        sinon.restore();
    });

    it('should load the key pair given inline', () => {
        const credentials = loadServiceUserCredentials({ accessKey: 'inlineAccess', secretKey: 'inlineSecret' }, log);

        assert.deepStrictEqual(credentials, { accessKeyId: 'inlineAccess', secretAccessKey: 'inlineSecret' });
    });

    it('should load the key pair of an external file', () => {
        const externalFile = path.join(dir, 'keys.json');
        fs.writeFileSync(externalFile, JSON.stringify({ accessKey: 'fileAccess', secretKey: 'fileSecret' }));

        const credentials = loadServiceUserCredentials({ externalFile }, log);

        assert.deepStrictEqual(credentials, { accessKeyId: 'fileAccess', secretAccessKey: 'fileSecret' });
    });

    it('should refuse an inline pair with one key, without naming the key', () => {
        assert.throws(
            () => loadServiceUserCredentials({ accessKey: 'halfAccessKey' }, log),
            err => /no key pair/.test(err.message) && !err.message.includes('halfAccessKey'),
        );
        assert.throws(() => loadServiceUserCredentials({ secretKey: 's' }, log), /no key pair/);
    });

    it('should take the pair of the file and not the inline keys', () => {
        const externalFile = path.join(dir, 'keys.json');
        fs.writeFileSync(externalFile, JSON.stringify({ accessKey: 'fileAccess', secretKey: 'fileSecret' }));

        const credentials = loadServiceUserCredentials(
            { externalFile, accessKey: 'inlineAccess', secretKey: 'inlineSecret' }, log);

        assert.deepStrictEqual(credentials, { accessKeyId: 'fileAccess', secretAccessKey: 'fileSecret' });
    });

    it('should not fall back to inline keys when the file is broken', () => {
        const externalFile = path.join(dir, 'missing.json');

        assert.throws(
            () => loadServiceUserCredentials(
                { externalFile, accessKey: 'inlineAccess', secretKey: 'inlineSecret' }, log),
            /no key pair/,
        );
    });

    it('should log the path and the error code of a file that cannot be read', () => {
        const externalFile = path.join(dir, 'missing.json');

        assert.throws(() => loadServiceUserCredentials({ externalFile }, log), /no key pair/);

        assert.strictEqual(log.error.callCount, 1);
        const [, fields] = log.error.firstCall.args;
        assert.deepStrictEqual(fields, { externalFile, code: 'ENOENT' });
    });

    it('should refuse a file with no secret key', () => {
        const externalFile = path.join(dir, 'half.json');
        fs.writeFileSync(externalFile, JSON.stringify({ accessKey: 'halfAccessKey' }));

        assert.throws(() => loadServiceUserCredentials({ externalFile }, log), /no key pair/);
    });

    it('should not log any part of a malformed key file', () => {
        const externalFile = path.join(dir, 'bad.json');
        fs.writeFileSync(externalFile, '{"accessKey":"a","secretKey":SUPERSECRETVALUE}');
        log = { error: sinon.stub(), warn: sinon.stub(), info: sinon.stub(), debug: sinon.stub() };

        assert.throws(() => loadServiceUserCredentials({ externalFile }, log), /no key pair/);

        const logged = JSON.stringify(Object.values(log).map(stub => stub.args));
        assert(!logged.includes('SUPERSECRE'), logged);
    });
});
