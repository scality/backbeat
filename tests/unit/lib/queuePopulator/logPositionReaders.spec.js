const assert = require('assert');

const LogReader = require('../../../../lib/queuePopulator/LogReader');
const logPositionReaders = require('../../../../lib/queuePopulator/logPositionReaders');

describe('logPositionReaders', () => {
    Object.entries(logPositionReaders).forEach(([logSource, Reader]) => {
        it(`should give a log position on every served log source (${logSource})`, () => {
            assert.strictEqual(typeof Reader.prototype.getRecordLogPosition, 'function');
            assert.notStrictEqual(Reader.prototype.getRecordLogPosition, LogReader.prototype.getRecordLogPosition);
        });
    });
});
