// What a send or a connect of the notification producer can end with, and
// what each ending means to the code that counts it. Every Kafka client gives
// its failures one of these kinds, so the counts do not depend on the client.

// The kind names are fixed snake_case labels that other code logs and counts.
/* eslint-disable camelcase */
// kind: the label of a drop class, and the input that the breaker gets
const KIND_TABLE = Object.freeze({
    timeout: { dropClass: 'endpoint_unreachable', outcome: 'timeout' },
    connect: { dropClass: 'endpoint_unreachable', outcome: 'failed_connect' },
    retriable: { dropClass: 'endpoint_unreachable', outcome: 'error' },
    unknown: { dropClass: 'endpoint_unreachable', outcome: 'error' },
    auth: { dropClass: 'endpoint_auth', outcome: 'refused_login' },
    authz: { dropClass: 'endpoint_forbidden', outcome: 'error' },
    topic_missing: { dropClass: 'endpoint_topic_missing', outcome: 'error' },
    too_large: { dropClass: 'message_permanent', outcome: 'bad_event' },
    // The producer was closed on purpose, so the event is not lost to the
    // destination and the breaker must not count it.
    closed: { dropClass: null, outcome: 'closed' },
});

/* eslint-enable camelcase */

const KINDS = Object.freeze(Object.keys(KIND_TABLE));

/* eslint-disable camelcase */
// A raw error can hold the record of the destination, with its credentials,
// so the message is our own text and never the text of the client.
const MESSAGES = Object.freeze({
    timeout: 'the destination did not answer in time',
    connect: 'the connection to the destination failed',
    retriable: 'the destination failed and may work later',
    unknown: 'the send failed for an unknown reason',
    auth: 'the destination refused the login',
    authz: 'the destination refused the action',
    topic_missing: 'the topic of the destination does not exist',
    too_large: 'the message is too large for the destination',
    closed: 'the producer is closed',
});

/* eslint-enable camelcase */

// A client code is a short label such as an error name or a number. Anything
// longer or with other characters is dropped, as it may carry free text.
const CODE_PATTERN = /^[A-Za-z0-9_.-]{1,64}$/;

function dropClassOf(kind) {
    return KIND_TABLE[kind].dropClass;
}

function outcomeOf(kind) {
    return KIND_TABLE[kind].outcome;
}

function safeCode(raw) {
    const code = raw && raw.code;
    if (typeof code === 'number' && Number.isFinite(code)) {
        return code;
    }
    if (typeof code === 'string' && CODE_PATTERN.test(code)) {
        return code;
    }
    return undefined;
}

class ProducerError extends Error {
    /**
     * @param {string} kind - one of KINDS
     * @param {string|number} [code] - the code of the client, if it has one
     */
    constructor(kind, code) {
        super(MESSAGES[kind]);
        this.name = 'ProducerError';
        this.kind = kind;
        if (code !== undefined) {
            this.code = code;
        }
    }

    // The error of a failed send. A kind that the producer does not know
    // becomes `unknown`. `closed` is the producer's own word for a close on
    // purpose, so a client that says it has lost its connection is counted.
    static fromSend(raw) {
        const kind = raw && raw.kind !== 'closed' && KINDS.includes(raw.kind) ? raw.kind : 'unknown';
        return new ProducerError(kind, safeCode(raw));
    }

    // The error of a failed connect. A refused login keeps its kind, as the
    // breaker reacts to it. All other failures count as a failed connect.
    static fromConnect(raw) {
        const kind = raw && raw.kind === 'auth' ? 'auth' : 'connect';
        return new ProducerError(kind, safeCode(raw));
    }
}

module.exports = { KINDS, dropClassOf, outcomeOf, ProducerError };
