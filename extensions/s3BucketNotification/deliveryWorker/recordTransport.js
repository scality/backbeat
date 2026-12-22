const {
    BackbeatRoutesClient,
    GetNotificationDestinationRecordCommand,
} = require('@scality/cloudserverclient');

/**
 * Reads a destination record from the internal route of CloudServer, signed
 * as the service user.
 */
class RecordTransport {
    /**
     * @param {Object} params - connection
     * @param {string} params.endpoint - URL of the internal port of CloudServer
     * @param {{ accessKeyId: string, secretAccessKey: string }} params.credentials - keys of the service user
     */
    constructor({ endpoint, credentials }) {
        // The retries belong to RecordClient, so the client makes one attempt.
        this._client = new BackbeatRoutesClient({
            endpoint,
            credentials,
            region: 'us-east-1',
            maxAttempts: 1,
        });
    }

    /**
     * @param {{ accountId: string, name: string }} id - destination, with its raw name
     * @param {Object} [options] - call options
     * @param {AbortSignal} [options.abortSignal] - ends the request
     * @return {Promise<{ record: (Object|undefined) }>} the answer
     */
    async getRecord({ accountId, name }, { abortSignal } = {}) {
        const { record } = await this._client.send(
            new GetNotificationDestinationRecordCommand({ AccountId: accountId, Name: name }),
            { abortSignal },
        );
        return { record };
    }
}

module.exports = { RecordTransport };
