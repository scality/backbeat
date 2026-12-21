'use strict';

const safeJsonParse = require('../../lib/util/safeJsonParse');

/**
 * Tells a bucket entry of the raft log from an object entry. A raft log
 * entry of a bucket has the bucket name in `bucket`, no key and the bucket
 * record in `value`.
 *
 * @param {Object} entry - log entry
 * @returns {boolean} true for a bucket entry
 */
function isBucketdBucketEntry(entry) {
    return entry.key === undefined;
}

/**
 * Reads the notification rules of a bucket entry.
 *
 * @param {Object} entry - log entry
 * @param {Object} value - parsed value of the entry
 * @returns {{ name: string, rules: (Object|undefined), error: (Error|null) }}
 * the bucket name, its rules (none for a deleted bucket or a bucket with no
 * rules) and the error when the attributes of the record do not parse
 */
function readBucketRules(entry, value) {
    const name = entry.bucket;
    // a deleted bucket has no attributes: its rules are gone
    if (entry.type === 'del') {
        return { name, rules: undefined, error: null };
    }
    const { error, result } = safeJsonParse(value?.attributes);
    if (error) {
        return { name, rules: undefined, error };
    }
    return { name, rules: result?.notificationConfiguration, error: null };
}

module.exports = { isBucketdBucketEntry, readBucketRules };
