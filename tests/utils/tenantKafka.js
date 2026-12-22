const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { execFile } = require('child_process');
const { promisify } = require('util');
const sinon = require('sinon');
// The package declares `exports` only, which the import resolver of the lint
// does not read.
// eslint-disable-next-line import/no-unresolved
const { Admin, Consumer } = require('@platformatic/kafka');

const { createProducer } = require('../../extensions/s3BucketNotification/deliveryWorker/producer');
const { platformaticClient } =
    require('../../extensions/s3BucketNotification/deliveryWorker/producer/platformaticClient');

const execFileAsync = promisify(execFile);

// The listeners of the tenant Kafka that .github/scripts/start_tenant_kafka.bash
// starts.
const PORTS = Object.freeze({
    admin: 19092,
    saslSsl: 19093,
    saslPlain: 19094,
    mtls: 19095,
    reauth: 19096,
    proxied: 19097,
    // Not a listener: the port of the test proxy, which the PROXIED listener
    // advertises, so that a client that connects there ends at the proxy.
    proxy: 19098,
});
// What the tests make on the broker has this prefix in its name, so that the
// sweep finds what a killed run left.
const NAME_PREFIX = 'bbn-';
const READ_BACK_LIMIT_MS = 10000;
const CONTAINER = 'tenant-kafka';
const KAFKA_BIN = '/opt/kafka/bin';
// The log.dirs of the broker, in .github/dockerfiles/tenant-kafka.
const LOG_DIR = '/tmp/tenant-kafka-logs';
const DEFAULT_MECHANISMS = Object.freeze(['SCRAM-SHA-512']);

// The folder of the certificates, or null when no tenant Kafka runs. The
// suite fails in CI, where it must run, and skips on a laptop only.
function tenantDir(context) {
    const dir = process.env.TENANT_KAFKA_DIR;
    if (dir) {
        return dir;
    }
    if (process.env.CI) {
        throw new Error('TENANT_KAFKA_DIR is not set: the tenant Kafka did not start');
    }
    context.skip();
    return null;
}

function certificates(dir) {
    const read = name => fs.readFileSync(path.join(dir, name), 'utf8');
    return {
        ca: read('ca.crt'),
        otherCa: read('other-ca.crt'),
        clientCert: read('client.crt'),
        clientKey: read('client.key'),
    };
}

function tool(name, args) {
    return execFileAsync('docker', ['exec', CONTAINER, `${KAFKA_BIN}/${name}`,
        '--bootstrap-server', `localhost:${PORTS.admin}`, ...args], { timeout: 20000 });
}

async function withAdmin(fn) {
    const admin = new Admin({ clientId: 'tenant-kafka-test', bootstrapBrokers: [`localhost:${PORTS.admin}`] });
    try {
        return await fn(admin);
    } finally {
        await admin.close();
    }
}

const WAIT_LIMIT_MS = 15000;
const WAIT_STEP_MS = 100;

// The broker applies a change a little after the tool that made it returns,
// and the producer does not retry, so a test waits until the broker shows it.
async function waitFor(what, check) {
    const deadline = Date.now() + WAIT_LIMIT_MS;
    while (!(await check())) {
        if (Date.now() >= deadline) {
            throw new Error(`${what} did not show on the broker`);
        }
        await new Promise(resolve => setTimeout(resolve, WAIT_STEP_MS));
    }
}

async function createTopic(topic) {
    await withAdmin(async admin => {
        await admin.createTopics({ topics: [topic], partitions: 1, replicas: 1 });
        await waitFor('the new topic', async () => (await admin.listTopics()).includes(topic));
    });
}

async function deleteTopicsWithPrefix(prefix) {
    await withAdmin(async admin => {
        const topics = (await admin.listTopics()).filter(topic => topic.startsWith(prefix));
        if (topics.length > 0) {
            await admin.deleteTopics({ topics });
        }
    });
}

function groupOf(topic) {
    return `${NAME_PREFIX}read-${topic}`;
}

async function deleteGroups(groups) {
    if (groups.length > 0) {
        await withAdmin(admin => admin.deleteGroups({ groups }));
    }
}

async function deleteGroupsWithPrefix(prefix) {
    await withAdmin(async admin => {
        const groups = [...(await admin.listGroups()).keys()].filter(group => group.startsWith(prefix));
        if (groups.length > 0) {
            await admin.deleteGroups({ groups });
        }
    });
}

async function deleteTopic(topic) {
    await withAdmin(admin => admin.deleteTopics({ topics: [topic] }));
}

async function describeUser(user) {
    const { stdout } = await tool('kafka-configs.sh', ['--describe', '--entity-type', 'users',
        '--entity-name', user]);
    return stdout;
}

// One request for each mechanism: the tool refuses two credentials of one
// user in one request.
async function addUser(user, password, mechanisms = DEFAULT_MECHANISMS) {
    await Promise.all(mechanisms.map(mechanism => tool('kafka-configs.sh', [
        '--alter', '--entity-type', 'users', '--entity-name', user,
        '--add-config', `${mechanism}=[password=${password}]`])));
    await waitFor('the new user', async () => {
        const shown = await describeUser(user);
        return mechanisms.every(mechanism => shown.includes(mechanism));
    });
}

async function removeUser(user, mechanisms = DEFAULT_MECHANISMS) {
    await Promise.all(mechanisms.map(mechanism => tool('kafka-configs.sh', [
        '--alter', '--entity-type', 'users', '--entity-name', user, '--delete-config', mechanism])));
    await waitFor('the removal of the user', async () => {
        const shown = await describeUser(user);
        return mechanisms.every(mechanism => !shown.includes(mechanism));
    });
}

// The user may describe the topic and nothing else: once a topic has an ACL,
// only what an ACL allows is permitted on it.
async function allowDescribeOnly(user, topic) {
    await tool('kafka-acls.sh', ['--add', '--allow-principal', `User:${user}`,
        '--operation', 'Describe', '--topic', topic]);
    await waitFor('the new ACL', async () => {
        const { stdout } = await tool('kafka-acls.sh', ['--list', '--topic', topic]);
        return stdout.includes(`User:${user}`);
    });
}

// Kafka keeps the ACLs of a topic after the topic is gone.
function removeAcls(topic) {
    return tool('kafka-acls.sh', ['--remove', '--force', '--topic', topic]);
}

// What a run that was killed left on the broker: its users and its ACLs,
// found by the prefix of their names. Its topics go with deleteTopicsWithPrefix.
async function removeLeftovers(prefix) {
    const users = await tool('kafka-configs.sh', ['--describe', '--entity-type', 'users']);
    const acls = await tool('kafka-acls.sh', ['--list']);
    const named = (text, pattern) => [...text.matchAll(pattern)].map(match => match[1])
        .filter(name => name.startsWith(prefix));
    const leftUsers = named(users.stdout, /for user-principal '([^']+)'/g);
    const leftAcls = named(acls.stdout, /name=([^,)]+)/g);
    await Promise.all([
        // The user may hold one mechanism only, so each removal may fail.
        ...leftUsers.flatMap(user => ['SCRAM-SHA-256', 'SCRAM-SHA-512'].map(mechanism => tool('kafka-configs.sh', [
            '--alter', '--entity-type', 'users', '--entity-name', user, '--delete-config', mechanism,
        ]).catch(() => {}))),
        ...[...new Set(leftAcls)].map(topic => removeAcls(topic)),
    ]);
}

// The compression codec that the broker stored for each batch of a topic,
// in the order of the batches. A consumer gets plain data whatever the codec,
// so only the log of the broker shows what the client sent.
async function storedCodecs(topic) {
    const segment = `${LOG_DIR}/${topic}-0/00000000000000000000.log`;
    const { stdout } = await execFileAsync('docker', ['exec', CONTAINER,
        `${KAFKA_BIN}/kafka-dump-log.sh`, '--files', segment], { timeout: 20000 });
    return [...stdout.matchAll(/compresscodec: (\S+)/g)].map(match => match[1]);
}

// The first `count` messages of a topic, read with the options that a
// producer uses.
async function readMessages(brokerOptions, topic, count) {
    const { bootstrapBrokers, sasl, tls } = brokerOptions;
    const consumer = new Consumer({
        clientId: 'tenant-kafka-test',
        groupId: groupOf(topic),
        bootstrapBrokers,
        sasl,
        tls,
    });
    let stream;
    let timer;
    try {
        stream = await consumer.consume({ topics: [topic], mode: 'earliest', autocommit: false });
        const read = (async () => {
            const messages = [];
            for await (const message of stream) {
                messages.push({ key: String(message.key), value: String(message.value) });
                if (messages.length === count) {
                    break;
                }
            }
            return messages;
        })();
        const limit = new Promise((resolve, reject) => {
            timer = setTimeout(() => reject(new Error('no message to read back')), READ_BACK_LIMIT_MS);
        });
        // When the limit wins, closing the stream ends the read: its result
        // is not awaited any more and must not become an unhandled rejection.
        read.catch(() => {});
        return await Promise.race([read, limit]);
    } finally {
        clearTimeout(timer);
        if (stream) {
            await stream.close();
        }
        await consumer.close(true);
    }
}

const SEND_TIMEOUT_MS = 3000;
const PASSWORD = 'Zx9-correct-horse';
const KEY = 'clé/ü✓';
const VALUE = Buffer.from('välue ✓');

function newLogger() {
    return {
        trace: sinon.stub(),
        debug: sinon.stub(),
        info: sinon.stub(),
        warn: sinon.stub(),
        error: sinon.stub(),
    };
}

/**
 * What a test of the tenant Kafka needs: its certificates, a logger, the
 * topics and users that a test makes, and the producers that it opens, all
 * removed after the test, with what a run that was killed left behind.
 */
class TenantFixture {
    constructor() {
        this.certs = null;
        this.log = newLogger();
        this._producers = [];
        // What the test made on the broker, so that its cleanup removes it.
        this.made = { users: [], topics: [], aclTopics: [] };
    }

    async start(context) {
        this.certs = certificates(tenantDir(context));
        await removeLeftovers(NAME_PREFIX);
        await deleteTopicsWithPrefix(NAME_PREFIX);
        await deleteGroupsWithPrefix(NAME_PREFIX);
    }

    async reset() {
        await this.cleanup();
        this.log = newLogger();
    }

    async cleanup() {
        const old = this.made;
        const producers = this._producers;
        this.made = { users: [], topics: [], aclTopics: [] };
        this._producers = [];
        // A missing item is not an error: a test may fail before it made it.
        const quietly = promise => Promise.resolve(promise).catch(() => {});
        try {
            for (const producer of producers) {
                await quietly(producer.close());
            }
            await Promise.all([
                ...old.users.map(({ user, mechanisms }) => quietly(removeUser(user, mechanisms))),
                ...old.aclTopics.map(topic => quietly(removeAcls(topic))),
            ]);
            await quietly(deleteGroups(old.topics.map(groupOf)));
            await Promise.all(old.topics.map(topic => quietly(deleteTopic(topic))));
        } finally {
            sinon.restore();
        }
    }

    // The user may describe the topic only, and the cleanup removes the ACL.
    async allowDescribeOnly(user, topic) {
        this.made.aclTopics.push(topic);
        await allowDescribeOnly(user, topic);
    }

    // A topic and a SCRAM user, each with a name of its own.
    async prepare({ topic = true, user = true, mechanisms = DEFAULT_MECHANISMS } = {}) {
        const id = crypto.randomBytes(4).toString('hex');
        const names = { topic: `${NAME_PREFIX}topic-${id}`, user: `${NAME_PREFIX}user-${id}` };
        if (topic) {
            this.made.topics.push(names.topic);
            await createTopic(names.topic);
        }
        if (user) {
            this.made.users.push({ user: names.user, mechanisms });
            await addUser(names.user, PASSWORD, mechanisms);
        }
        return names;
    }

    recordOf({ topic, auth, port, compression = 'none' }) {
        return {
            Name: 'dest-a',
            Type: 'kafka',
            Connection: {
                Brokers: [`localhost:${port}`],
                Topic: topic,
                RequiredAcks: -1,
                CompressionType: compression,
            },
            Auth: auth,
        };
    }

    scramOver(user, password, mechanism = 'SCRAM-SHA-512', ca = this.certs.ca) {
        return {
            Type: 'sasl_ssl',
            Sasl: { Mechanism: mechanism, Username: user, Password: password },
            Tls: { CaCertificate: ca },
        };
    }

    producerOf(record) {
        const producer = createProducer(record, {
            client: platformaticClient, sendTimeoutMs: SEND_TIMEOUT_MS, log: this.log,
        });
        this._producers.push(producer);
        return producer;
    }
}

module.exports = {
    PORTS,
    TenantFixture,
    SEND_TIMEOUT_MS,
    PASSWORD,
    KEY,
    VALUE,
    readMessages,
    storedCodecs,
    removeUser,
};
