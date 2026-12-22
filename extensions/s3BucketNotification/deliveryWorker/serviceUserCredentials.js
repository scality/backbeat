const CredentialsManager = require('../../../lib/credentials/CredentialsManager');

/**
 * Gives the key pair of the service user that may read destination records.
 * The pair is set inline or read from an external file.
 *
 * @param {Object} params - keys
 * @param {string} [params.accessKey] - access key
 * @param {string} [params.secretKey] - secret key
 * @param {string} [params.externalFile] - JSON file with `accessKey` and `secretKey`
 * @param {Object} log - werelogs logger
 * @return {{ accessKeyId: string, secretAccessKey: string }} the pair, as the client takes it
 * @throws {Error} when no key pair results. The message names no key.
 */
function loadServiceUserCredentials(params, log) {
    // Node quotes part of a malformed file in its parse error, so the helper
    // gets a logger that passes on the code of the error and never the message.
    let code;
    const redactingLog = {
        error(msg, fields) {
            code = fields?.error?.code || fields?.error?.name;
        },
    };
    // A file that is set is the only source: a broken file must not hand the
    // service user over to inline keys.
    const source = params.externalFile ? { externalFile: params.externalFile } : params;
    const { accessKey, secretKey } = CredentialsManager.resolveExternalFileSync(source, redactingLog);
    if (!accessKey || !secretKey) {
        log.error('no key pair for the service user of the destination records', {
            externalFile: params.externalFile,
            code,
        });
        throw new Error('no key pair for the service user of the destination records');
    }
    return { accessKeyId: accessKey, secretAccessKey: secretKey };
}

module.exports = { loadServiceUserCredentials };
