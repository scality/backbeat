// This delivery worker test lives in the queue populator suite because the CI job of
// that suite runs a CloudServer.
const assert = require('assert');
const crypto = require('crypto');
const {
    NotificationDestinationsClient,
    CreateNotificationDestinationCommand,
    DeleteNotificationDestinationCommand,
    ListNotificationDestinationsCommand,
} = require('@scality/cloudserverclient');

const { RecordClient, RecordFetchError } =
    require('../../../extensions/s3BucketNotification/deliveryWorker/recordClient');
const { RecordTransport } =
    require('../../../extensions/s3BucketNotification/deliveryWorker/recordTransport');
const { loadServiceUserCredentials } =
    require('../../../extensions/s3BucketNotification/deliveryWorker/serviceUserCredentials');

// The refusal case logs its failure on purpose, so the logger stays silent
const silentLog = { trace() {}, debug() {}, info() {}, warn() {}, error() {} };

const host = process.env.CLOUDSERVER_HOST || 'localhost';
const s3Endpoint = `http://${host}:8000`;
const internalEndpoint = `http://${host}:${process.env.CLOUDSERVER_INTERNAL_PORT || 8002}`;

// The service user of the CI server is the root of the first in-memory
// account. The second account is a user that must be refused.
const serviceUser = { accessKey: 'accessKey1', secretKey: 'verySecretKey1' };
const otherUser = { accessKey: 'accessKey2', secretKey: 'verySecretKey2' };
const accountId = '123456789012';
const namePrefix = 'record-fetch-';

const configuration = {
    Type: 'kafka',
    Connection: { Brokers: ['broker1.example.com:9093'], Topic: 'bucket-events' },
    Auth: {
        Type: 'sasl_ssl',
        Sasl: { Mechanism: 'SCRAM-SHA-512', Username: 'events', Password: 'secret' },
        Tls: { CaCertificate: '-----BEGIN CERTIFICATE-----...' },
    },
};

// Needs a CloudServer with the record route. The mongo profile has none, and
// a run on the default CloudServer image fails for the same reason.
(process.env.PROFILE === 'mongo' ? describe.skip : describe)('destination record fetch on CloudServer', () => {
    let destinations;
    let created;

    function recordClientFor(keys) {
        const credentials = loadServiceUserCredentials(keys, silentLog);
        const transport = new RecordTransport({ endpoint: internalEndpoint, credentials });
        return new RecordClient({ transport, log: silentLog });
    }

    // Removes what this test created, and what a crashed earlier run left
    async function removeCreated() {
        let leftovers = [];
        try {
            const listed = await destinations.send(new ListNotificationDestinationsCommand({}));
            leftovers = (listed.NotificationDestinations || [])
                .map(destination => destination.Name)
                .filter(name => name.startsWith(namePrefix));
        } catch (err) {
            process.stderr.write(`could not list destinations: ${err.name}\n`);
        }
        const names = [...new Set([...created, ...leftovers])];
        created = [];
        for (const name of names) {
            try {
                await destinations.send(new DeleteNotificationDestinationCommand({ Name: name }));
            } catch (err) {
                if (err.name !== 'NoSuchDestination') {
                    process.stderr.write(`could not delete ${name}: ${err.name}\n`);
                }
            }
        }
    }

    beforeEach(async () => {
        created = [];
        destinations = new NotificationDestinationsClient({
            endpoint: s3Endpoint,
            region: 'us-east-1',
            credentials: { accessKeyId: serviceUser.accessKey, secretAccessKey: serviceUser.secretKey },
        });
        await removeCreated();
    });

    afterEach(async () => {
        await removeCreated();
        destinations.destroy();
    });

    async function createDestination() {
        const name = `${namePrefix}${crypto.randomBytes(4).toString('hex')}`;
        created.push(name);
        await destinations.send(new CreateNotificationDestinationCommand({
            Name: name,
            NotificationDestination: configuration,
        }));
        return name;
    }

    it('should fetch the record of a destination', async () => {
        const name = await createDestination();

        const result = await recordClientFor(serviceUser).fetchRecord({ accountId, name });

        assert.strictEqual(result.found, true);
        assert.strictEqual(result.record.Name, name);
        assert.strictEqual(result.record.Connection.Topic, 'bucket-events');
        assert.strictEqual(result.record.Auth.Sasl.Password, 'secret');
    });

    it('should refuse a user that is not the service user', async () => {
        const name = await createDestination();

        await assert.rejects(
            recordClientFor(otherUser).fetchRecord({ accountId, name }),
            err => err instanceof RecordFetchError &&
                err.kind === 'denied' && err.httpCode === 403 && err.attempts === 1,
        );
    });

    it('should report a destination that does not exist', async () => {
        const name = `${namePrefix}missing-${crypto.randomBytes(4).toString('hex')}`;

        const result = await recordClientFor(serviceUser).fetchRecord({ accountId, name });

        assert.deepStrictEqual(result, { found: false });
    });
});
