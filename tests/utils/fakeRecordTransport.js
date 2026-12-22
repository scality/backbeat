/**
 * A scripted stand-in for RecordTransport. Each call to `getRecord` takes the
 * next scripted result:
 *  - `{ record }` resolves `{ record }`
 *  - `{ error }` rejects with that error
 *  - `'never'` never settles, whatever the abort signal does
 *  - `'abortable'` rejects with an abort error as soon as the signal aborts
 *  - `'manual'` stays pending until the test settles `manual[n]`
 * A call with nothing scripted rejects, so a test that expects fewer calls
 * fails loudly.
 */
function createFakeRecordTransport(results = []) {
    const script = [...results];
    const calls = [];
    const manual = [];

    const getRecord = (args, { abortSignal } = {}) => {
        calls.push({ args, abortSignal, at: Date.now() });
        const result = script.shift();
        if (result === undefined) {
            return Promise.reject(new Error('no result scripted for this call'));
        }
        if (result === 'never') {
            return new Promise(() => {});
        }
        if (result === 'abortable') {
            return new Promise((resolve, reject) => {
                abortSignal.addEventListener('abort', () =>
                    reject(Object.assign(new Error('aborted'), { name: 'AbortError' })));
            });
        }
        if (result === 'manual') {
            return new Promise((resolve, reject) => manual.push({ resolve, reject }));
        }
        if (result.error) {
            return Promise.reject(result.error);
        }
        return Promise.resolve({ record: result.record });
    };

    return { getRecord, calls, manual };
}

module.exports = { createFakeRecordTransport };
