'use strict';

const { NotificationDestination } = require('@scality/arsenal').models;

const safeJsonParse = require('../../../lib/util/safeJsonParse');
const { transformToSpec } = require('../../notification/utils/message');
const { envelopeVersion } = require('../constants');
const { dropClasses } = require('./constants');

const isNonEmptyString = value => typeof value === 'string' && value !== '';

/**
 * Reads the message that the populator published for a tenant destination.
 *
 * A message that cannot be delivered has a drop class, and the fields that
 * were read, so that the caller can log what it dropped.
 *
 * @param {(Buffer|string)} value - value of the Kafka entry
 * @returns {{ event: Object, destination: { accountId: string, name: string } }
 * | { dropClass: string, event: (Object|undefined) }} the event and the
 * parsed ARN of its destination, or the class under which to drop it
 */
function readTenantEvent(value) {
    const { error, result: event } = safeJsonParse(String(value));
    if (error || event === null || typeof event !== 'object' || Array.isArray(event)) {
        return { dropClass: dropClasses.messagePermanent };
    }
    if (event.destinationArn === undefined || event.destinationArn === null) {
        return { dropClass: dropClasses.legacyUnstamped, event };
    }
    if (event.envelopeVersion !== envelopeVersion || !isNonEmptyString(event.bucket) ||
        !isNonEmptyString(event.key) || !isNonEmptyString(event.sequencer)) {
        return { dropClass: dropClasses.messagePermanent, event };
    }
    const destination = NotificationDestination.parseArn(event.destinationArn);
    if (destination === null) {
        return { dropClass: dropClasses.destinationMissing, event };
    }
    if (NotificationDestination.isGlobal(destination)) {
        return { dropClass: dropClasses.globalUnrouted, event };
    }
    return { event, destination };
}

/**
 * Builds the message that the tenant receives: the S3 event of the legacy
 * notification, and the key that keeps the events of one object in order.
 *
 * @param {Object} event - event that readTenantEvent returned
 * @returns {{ key: string, value: Buffer }} the Kafka key and value to send
 */
function buildS3Message(event) {
    const message = transformToSpec(event);
    // the legacy function writes null here, and the receiver needs the
    // sequencer to drop a duplicate
    message.Records[0].s3.object.sequencer = event.sequencer;
    return {
        key: `${event.bucket}/${event.key}`,
        value: Buffer.from(JSON.stringify(message)),
    };
}

module.exports = { readTenantEvent, buildS3Message };
