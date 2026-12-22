'use strict';

module.exports = {
    // how many events one worker handles at once
    concurrency: 200,
    // where a consumer group with no committed offset starts: an event
    // published before the first start must still be delivered
    fromOffset: 'earliest',
    // the label under which the worker logs an event that it does not deliver
    dropClasses: {
        messagePermanent: 'message_permanent',
        legacyUnstamped: 'legacy_unstamped',
        destinationMissing: 'destination_missing',
        globalUnrouted: 'global_unrouted',
        recordUnavailable: 'record_unavailable',
        recordFetchDenied: 'record_fetch_denied',
        internalError: 'internal_error',
    },
    // the kind of a failed fetch that the worker counts as denied
    deniedFetchKind: 'denied',
};
