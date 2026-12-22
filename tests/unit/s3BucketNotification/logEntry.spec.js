const assert = require('assert');

const { formatSequencer } = require('../../../extensions/s3BucketNotification/logEntry');

describe('formatSequencer', () => {
    it('should format the sequencer as 24 hex characters', () => {
        assert.strictEqual(formatSequencer({ offset: 1234, entryIndex: 1 }), '00000000000004D200000001');
        assert.strictEqual(formatSequencer({ offset: 0, entryIndex: 0 }), '000000000000000000000000');
        assert.strictEqual(
            formatSequencer({ offset: Number.MAX_SAFE_INTEGER, entryIndex: 0xffffffff }),
            '001FFFFFFFFFFFFFFFFFFFFF');
    });

    it('should order sequencers as the log orders writes', () => {
        const written = [
            { offset: 9, entryIndex: 1 },
            { offset: 10, entryIndex: 0 },
            { offset: 10, entryIndex: 9 },
            { offset: 10, entryIndex: 10 },
            { offset: 255, entryIndex: 0 },
        ].map(formatSequencer);
        assert.deepStrictEqual([...written].reverse().sort(), written);
    });

    [
        ['no argument', undefined],
        ['null', null],
        ['no offset', { entryIndex: 0 }],
        ['no entry index', { offset: 1 }],
        ['an offset that is NaN', { offset: NaN, entryIndex: 0 }],
        ['an offset that is Infinity', { offset: Infinity, entryIndex: 0 }],
        ['an offset that is a string', { offset: '5', entryIndex: 0 }],
        ['an entry index that is a string', { offset: 1, entryIndex: '0' }],
        ['an entry index that is Infinity', { offset: 1, entryIndex: Infinity }],
        ['an entry index that is NaN', { offset: 1, entryIndex: NaN }],
        ['offset -1', { offset: -1, entryIndex: 0 }],
        ['offset above the largest safe integer', { offset: Number.MAX_SAFE_INTEGER + 1, entryIndex: 0 }],
        ['offset 1.5', { offset: 1.5, entryIndex: 0 }],
        ['entry index -1', { offset: 1, entryIndex: -1 }],
        ['entry index 1.5', { offset: 1, entryIndex: 1.5 }],
        ['entry index 2^32', { offset: 1, entryIndex: 2 ** 32 }],
    ].forEach(([description, logPosition]) => {
        it(`should give no value for a position that is missing or does not fit (${description})`, () => {
            assert.strictEqual(formatSequencer(logPosition), undefined);
        });
    });
});
