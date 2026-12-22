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

const OFFSET_WIDTH = 16;
const ENTRY_INDEX_WIDTH = 8;
const MAX_ENTRY_INDEX = 2 ** (4 * ENTRY_INDEX_WIDTH) - 1;

/**
 * Builds the sequencer of an entry from its position in the log. Both parts
 * have a fixed width, so that two sequencers compare as plain strings in the
 * order the log wrote their entries.
 *
 * @param {{ offset: number, entryIndex: number }} [logPosition] - position
 * of the record in the log and index of the entry in the record
 * @returns {(string|undefined)} 24 upper-case hex characters, or undefined
 * when the position is missing or a part does not fit its width
 */
function formatSequencer(logPosition) {
    const offset = logPosition?.offset;
    const entryIndex = logPosition?.entryIndex;
    if (!Number.isSafeInteger(offset) || offset < 0 ||
        !Number.isSafeInteger(entryIndex) || entryIndex < 0 || entryIndex > MAX_ENTRY_INDEX) {
        return undefined;
    }
    return offset.toString(16).toUpperCase().padStart(OFFSET_WIDTH, '0') +
        entryIndex.toString(16).toUpperCase().padStart(ENTRY_INDEX_WIDTH, '0');
}

module.exports = { isBucketdBucketEntry, readBucketRules, formatSequencer };
