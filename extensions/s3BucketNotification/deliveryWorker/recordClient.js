const BackbeatTask = require('../../../lib/tasks/BackbeatTask');

const ATTEMPT_TIMEOUT_MS = 2000;
const MAX_RETRIES = 2;
const RETRY_BACKOFF = { min: 1000, max: 2000, factor: 2 };

const KIND_UNAVAILABLE = 'unavailable';
const KIND_DENIED = 'denied';

// A client code is a short label such as an error name. Any other value gets
// one constant label, because it can carry free text from the answer of
// CloudServer, and the record in that answer holds credentials.
const CODE_PATTERN = /^[A-Za-z0-9_.-]{1,64}$/;
const FALLBACK_CODE = 'Error';

function safeCode(raw) {
    return typeof raw === 'string' && CODE_PATTERN.test(raw) ? raw : FALLBACK_CODE;
}

/**
 * Why a fetch of a destination record failed.
 *
 * It holds the class of the failure and codes only. The message of the client
 * error, its body and its response are left out on purpose: for an unreadable
 * answer they can quote the record, which holds the destination credentials.
 */
class RecordFetchError extends Error {
    /**
     * @param {Object} params - failure details
     * @param {string} params.kind - `unavailable` (retried) or `denied`
     * @param {number|null} params.httpCode - HTTP status, null when none came
     * @param {string} params.code - error code, such as `ECONNREFUSED`
     * @param {number} params.attempts - attempts made so far
     */
    constructor({ kind, httpCode, code, attempts }) {
        super(`destination record fetch failed: ${kind}`);
        this.name = 'RecordFetchError';
        this.kind = kind;
        this.httpCode = httpCode;
        this.code = code;
        this.attempts = attempts;
    }
}

function isRecordObject(record) {
    return record !== null && typeof record === 'object' && !Array.isArray(record);
}

/**
 * Sorts the error of the transport into a missing record, or a failure class.
 * The first row that fits wins.
 *
 * @param {Error} err - error as a Smithy client raises it
 * @return {{ missing: boolean, kind: string, httpCode: (number|null), code: string }} class
 */
function classify(err) {
    const httpCode = err?.$metadata?.httpStatusCode ?? null;
    const code = safeCode(err?.code || err?.name);
    if (httpCode === 404 && err.name === 'NoSuchDestination') {
        return { missing: true, kind: null, httpCode, code };
    }
    // 408 and 429 are temporary, as a proxy in front of the server can send them
    if (httpCode === null || httpCode >= 500 || httpCode === 408 || httpCode === 429
        || (httpCode >= 200 && httpCode < 300)) {
        return { missing: false, kind: KIND_UNAVAILABLE, httpCode, code };
    }
    return { missing: false, kind: KIND_DENIED, httpCode, code };
}

/**
 * Gets the stored record of a tenant destination, with retries.
 */
class RecordClient {
    /**
     * @param {Object} params - dependencies
     * @param {Object} params.transport - gives `getRecord({ accountId, name }, { abortSignal })`
     * @param {Object} params.log - werelogs logger
     */
    constructor({ transport, log }) {
        this._transport = transport;
        this._log = log;
        this._task = new BackbeatTask({ maxRetries: MAX_RETRIES, backoff: RETRY_BACKOFF });
    }

    /**
     * One attempt, ended by its own timer even if the transport ignores the
     * abort signal. A late answer of the transport is dropped.
     *
     * @param {{ accountId: string, name: string }} id - destination, as parsed from its ARN
     * @param {number} attempts - number of this attempt, from 1
     * @return {Promise<{ found: boolean, record: (Object|undefined) }>} the answer
     */
    async _attempt(id, attempts) {
        const controller = new AbortController();
        let timer;
        const timedOut = new Promise((resolve, reject) => {
            timer = setTimeout(() => {
                // Reject first: a transport that honors the signal rejects
                // with an abort error inside abort(), which must not win.
                reject(new RecordFetchError({
                    kind: KIND_UNAVAILABLE, httpCode: null, code: 'AttemptTimeout', attempts,
                }));
                controller.abort();
            }, ATTEMPT_TIMEOUT_MS);
        });
        try {
            const answer = await Promise.race([
                this._transport.getRecord(id, { abortSignal: controller.signal }),
                timedOut,
            ]);
            if (!isRecordObject(answer?.record)) {
                throw new RecordFetchError({
                    kind: KIND_UNAVAILABLE, httpCode: 200, code: 'NoRecord', attempts,
                });
            }
            return { found: true, record: answer.record };
        } catch (err) {
            if (err instanceof RecordFetchError) {
                throw err;
            }
            const { missing, kind, httpCode, code } = classify(err);
            if (missing) {
                return { found: false };
            }
            throw new RecordFetchError({ kind, httpCode, code, attempts });
        } finally {
            clearTimeout(timer);
        }
    }

    /**
     * @param {{ accountId: string, name: string }} id - destination, as parsed from its ARN
     * @return {Promise<{ found: true, record: Object } | { found: false }>} the record, or its absence
     * @throws {RecordFetchError} when no answer could be had
     */
    async fetchRecord({ accountId, name }) {
        let attempts = 0;
        try {
            return await this._task.retry({
                actionDesc: 'fetching a destination record',
                logFields: { accountId, name },
                shouldRetryFunc: err => err.kind === KIND_UNAVAILABLE,
                log: this._log,
                actionFunc: done => {
                    attempts += 1;
                    this._attempt({ accountId, name }, attempts).then(
                        result => done(null, result),
                        err => done(err),
                    );
                },
            });
        } catch (caught) {
            // Rebuilt, because the retry helper adds fields to the error it sees
            const { kind, httpCode, code, attempts: made } = caught;
            const err = new RecordFetchError({ kind, httpCode, code, attempts: made });
            this._log.error('could not fetch the destination record', {
                method: 'RecordClient.fetchRecord',
                accountId,
                name,
                kind: err.kind,
                httpCode: err.httpCode,
                code: err.code,
                attempts: err.attempts,
            });
            throw err;
        }
    }
}

module.exports = { RecordClient, RecordFetchError };
