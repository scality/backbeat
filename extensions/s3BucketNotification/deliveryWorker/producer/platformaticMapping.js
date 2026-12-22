// What the platformatic Kafka client needs from the destination record and
// from the library: the options of its producer, and the kind and code of
// each library error. Nothing here reads a message of the library: it can
// hold the record, with its credentials.

// The package declares `exports` only, which the import resolver of the lint
// does not read.
// eslint-disable-next-line import/no-unresolved
const lib = require('@platformatic/kafka');

const CLIENT_ID = 'backbeat-s3-bucket-notification';
const MIN_REQUEST_TIMEOUT_MS = 10000;
const CONNECT_TIMEOUT_MS = 10000;
const MAX_RESPONSE_BYTES = 1024 * 1024;
const MAX_DEPTH = 6;

const SASL_MECHANISMS = Object.freeze(['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512']);

function saslOf(auth) {
    const sasl = auth.Sasl;
    if (!sasl || !SASL_MECHANISMS.includes(sasl.Mechanism)) {
        throw new Error('the destination login mechanism is not supported');
    }
    return { mechanism: sasl.Mechanism, username: sasl.Username, password: sasl.Password };
}

function caOf(tls) {
    return tls && tls.CaCertificate ? { ca: tls.CaCertificate } : {};
}

function mtlsOf(tls) {
    if (!tls || !tls.ClientCertificate || !tls.ClientKey) {
        throw new Error('the destination client certificate or its key is missing');
    }
    const options = { cert: tls.ClientCertificate, key: tls.ClientKey, ...caOf(tls) };
    if (tls.ClientKeyPassword) {
        options.passphrase = tls.ClientKeyPassword;
    }
    return options;
}

// The login and the TLS options of an Auth block. The text of an error never
// holds a value of the record.
function authOptionsOf(auth) {
    switch (auth && auth.Type) {
    case 'none':
        return {};
    case 'sasl_plaintext':
        return { sasl: saslOf(auth) };
    case 'sasl_ssl':
        return { sasl: saslOf(auth), tls: caOf(auth.Tls) };
    case 'mtls':
        return { tls: mtlsOf(auth.Tls) };
    default:
        throw new Error('the destination auth type is not supported');
    }
}

/**
 * The acks and the compression of the record are not here: the client gives
 * them with each send.
 *
 * @param {object} record - the destination record
 * @param {object} options
 * @param {number} options.sendTimeoutMs - the deadline of each send
 * @returns {object} the options of a producer of the library
 * @throws {Error} with a text of our own when the record asks for a login
 *   that the client does not support
 */
function producerOptionsOf(record, { sendTimeoutMs }) {
    // The library destroys a connection whose request passes requestTimeout,
    // so a long send must not be cut by it.
    const requestTimeoutMs = Math.max(MIN_REQUEST_TIMEOUT_MS, sendTimeoutMs);
    return {
        clientId: CLIENT_ID,
        bootstrapBrokers: [...record.Connection.Brokers],
        retries: 0,
        idempotent: false,
        autocreateTopics: false,
        repeatOnStaleMetadata: true,
        maxResponseBytes: MAX_RESPONSE_BYTES,
        connectTimeout: CONNECT_TIMEOUT_MS,
        sendTimeout: sendTimeoutMs,
        requestTimeout: requestTimeoutMs,
        timeout: requestTimeoutMs,
        ...authOptionsOf(record.Auth),
    };
}

const SOCKET_CODES = Object.freeze(new Set([
    'ECONNREFUSED', 'ECONNRESET', 'ENOTFOUND', 'EAI_AGAIN', 'EHOSTUNREACH', 'ENETUNREACH', 'ETIMEDOUT', 'EPIPE',
]));
// The certificate test of the library, then the codes of Node.js for TLS.
const CERTIFICATE_CODE = /^(UNABLE_TO_|SELF_SIGNED_|CERT_|ERR_SSL_|ERR_TLS_|ERR_OSSL_)/;
const CERTIFICATE_CODES = Object.freeze(new Set([
    'DEPTH_ZERO_SELF_SIGNED_CERT', 'ERR_TLS_CERT_ALTNAME_INVALID', 'HOSTNAME_MISMATCH',
]));

const SASL_IDS = Object.freeze(new Set([
    'SASL_AUTHENTICATION_FAILED', 'ILLEGAL_SASL_STATE', 'UNSUPPORTED_SASL_MECHANISM',
]));
const AUTHZ_IDS = Object.freeze(new Set([
    'TOPIC_AUTHORIZATION_FAILED', 'CLUSTER_AUTHORIZATION_FAILED', 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED',
]));
// A broker that refuses the content of one event (INVALID_RECORD, for one)
// is left out of every set here, so it stays `unknown`. That is not a size
// limit, and a destination that refuses every event of the worker must count
// as failing, which `too_large` does not.
const TOO_LARGE_IDS = Object.freeze(new Set(['MESSAGE_TOO_LARGE', 'RECORD_LIST_TOO_LARGE']));

function isCodeAllowed(code) {
    return typeof code === 'string' && (SOCKET_CODES.has(code) || CERTIFICATE_CODES.has(code) ||
        CERTIFICATE_CODE.test(code));
}

// Every error of the tree, outer first, once each, down to MAX_DEPTH. Each
// node knows the nodes under it.
function walk(root) {
    const nodes = [];
    const seen = new Set();
    function visit(err, depth) {
        if (!err || typeof err !== 'object' || seen.has(err) || depth > MAX_DEPTH) {
            return null;
        }
        seen.add(err);
        const node = { err, children: [] };
        nodes.push(node);
        const below = [...(Array.isArray(err.errors) ? err.errors : []), err.cause];
        for (const child of below) {
            const found = visit(child, depth + 1);
            if (found) {
                node.children.push(found);
            }
        }
        return node;
    }
    visit(root, 0);
    return nodes;
}

function subtree(node) {
    return [node, ...node.children.flatMap(subtree)];
}

const isProtocol = node => node.err instanceof lib.ProtocolError;
const protocolIn = ids => node => isProtocol(node) && ids.has(node.err.apiId);

// Each row of the table gives the node that makes the kind, or nothing.
const ROWS = [
    { kind: 'auth', find: nodes => nodes.find(protocolIn(SASL_IDS)) },
    { kind: 'authz', find: nodes => nodes.find(protocolIn(AUTHZ_IDS)) },
    { kind: 'too_large', find: nodes => nodes.find(protocolIn(TOO_LARGE_IDS)) },
    { kind: 'topic_missing', find: nodes => nodes.find(protocolIn(new Set(['UNKNOWN_TOPIC_OR_PARTITION']))) },
    { kind: 'timeout', find: nodes => nodes.find(node => node.err instanceof lib.TimeoutError) ||
        nodes.find(protocolIn(new Set(['REQUEST_TIMED_OUT']))) },
    // A login refused with no answer of the broker, no timeout and no lost
    // connection under it.
    { kind: 'auth', find: nodes => nodes.find(node => node.err instanceof lib.AuthenticationError &&
        !subtree(node).some(below => isProtocol(below) || below.err instanceof lib.TimeoutError ||
            below.err instanceof lib.NetworkError)) },
    // A connection that was open and is lost, with no cause to name.
    { kind: 'retriable', find: nodes => nodes.find(node => node.err instanceof lib.NetworkError &&
        !node.err.cause) },
    // A connection that could not be made, and says why.
    { kind: 'connect', find: nodes => nodes.find(node => node.err instanceof lib.NetworkError) },
    { kind: 'retriable', find: nodes => nodes.find(node => isProtocol(node) && node.err.canRetry === true) },
];

// The code comes from the node that gives the kind, or from a node under it.
// A code of another branch of the tree belongs to another failure: a timeout
// must not take the code of a refused connection beside it.
function codeOf(matched) {
    if (isProtocol(matched) && typeof matched.err.apiId === 'string') {
        return matched.err.apiId;
    }
    const socket = subtree(matched).find(node => isCodeAllowed(node.err.code));
    if (socket) {
        return socket.err.code;
    }
    // The library gives a TimeoutError the code of a network error, so the
    // code of its class is read.
    const own = matched.err instanceof lib.TimeoutError ? lib.TimeoutError.code : matched.err.code;
    return typeof own === 'string' && own.startsWith('PLT_KFK_') ? own : undefined;
}

/**
 * @param {*} err - a rejection of the library
 * @returns {{ kind: string, code: (string|undefined) }} one of the kinds of
 *   sendResult, and a code that is safe to log
 */
function kindOf(err) {
    const nodes = walk(err);
    for (const { kind, find } of ROWS) {
        const matched = find(nodes);
        if (matched) {
            return { kind, code: codeOf(matched) };
        }
    }
    return { kind: 'unknown', code: undefined };
}

module.exports = { producerOptionsOf, kindOf, CLIENT_ID };
