'use strict';

const { promisify } = require('util');
const Kafka = require('node-rdkafka');

const testConfig = require('../config.json');

const topicPrefix = 's3bn-worker-ft-';
const ADMIN_TIMEOUT_MS = 10000;

/**
 * @returns {string} a topic name that no other run uses
 */
function newTopicName() {
    return `${topicPrefix}${Math.random().toString(36).slice(2, 10)}`;
}

function connectAdmin() {
    return Kafka.AdminClient.create({
        'client.id': 'delivery-worker-test-admin',
        'metadata.broker.list': testConfig.kafka.hosts,
    });
}

/**
 * Creates a topic with one partition. A topic that exists is not an error.
 *
 * @param {string} topic - topic name
 * @returns {Promise<undefined>} resolves when the topic exists
 */
async function createTopic(topic) {
    const admin = connectAdmin();
    try {
        await promisify(admin.createTopic).call(admin, {
            topic,
            num_partitions: 1, // eslint-disable-line camelcase
            replication_factor: 1, // eslint-disable-line camelcase
        }, ADMIN_TIMEOUT_MS);
    } catch (err) {
        if (err.code !== 36) { // the topic exists already
            throw err;
        }
    } finally {
        admin.disconnect();
    }
}

/**
 * Lists the topics that a test run made, with the prefix of this helper.
 *
 * @returns {Promise<string[]>} topic names
 */
async function listTestTopics() {
    const client = new Kafka.Producer({ 'metadata.broker.list': testConfig.kafka.hosts });
    try {
        await promisify(client.connect).call(client, {});
        const metadata = await promisify(client.getMetadata).call(client, { timeout: ADMIN_TIMEOUT_MS });
        return metadata.topics.map(t => t.name).filter(name => name.startsWith(topicPrefix));
    } finally {
        client.disconnect();
    }
}

/**
 * Deletes the topics that a crashed earlier run left, and the given ones. One
 * failed deletion is logged, and the next one runs.
 *
 * @returns {Promise<undefined>} resolves when each deletion ran
 */
async function removeTestTopics() {
    const topics = await listTestTopics();
    const admin = connectAdmin();
    try {
        for (const topic of topics) {
            try {
                await promisify(admin.deleteTopic).call(admin, topic, ADMIN_TIMEOUT_MS);
            } catch (err) {
                if (err.code !== 3) { // the topic is gone already
                    console.error(`could not delete topic ${topic}: ${err.message}`); // eslint-disable-line no-console
                }
            }
        }
    } finally {
        admin.disconnect();
    }
}

module.exports = { newTopicName, createTopic, removeTestTopics, topicPrefix };
