const net = require('net');

// The API key of a Produce request in the Kafka protocol.
const PRODUCE_API_KEY = 0;
const FRAME_HEADER_BYTES = 6; // 4 for the length, 2 for the API key

/**
 * A TCP proxy in front of a Kafka listener, for tests that need a request
 * that the broker never gets. It reads the frames that the client sends, and
 * can keep each Produce request, or every byte, from the broker.
 */
class HoldingProxy {
    constructor({ port, targetPort }) {
        this._port = port;
        this._targetPort = targetPort;
        this._holdProduce = false;
        this._holdAll = false;
        this._sockets = new Set();
        this._server = net.createServer(socket => this._onClient(socket));
    }

    start() {
        return new Promise((resolve, reject) => {
            this._server.once('error', reject);
            this._server.listen(this._port, '127.0.0.1', () => {
                this._server.off('error', reject);
                resolve();
            });
        });
    }

    async stop() {
        for (const socket of this._sockets) {
            socket.destroy();
        }
        this._sockets.clear();
        if (this._server.listening) {
            await new Promise(resolve => this._server.close(resolve));
        }
    }

    holdProduce() {
        this._holdProduce = true;
    }

    holdAll() {
        this._holdAll = true;
    }

    _track(socket) {
        this._sockets.add(socket);
        socket.on('close', () => this._sockets.delete(socket));
        socket.on('error', () => {});
    }

    _onClient(client) {
        this._track(client);
        if (this._holdAll) {
            return;
        }
        const upstream = net.connect(this._targetPort, '127.0.0.1');
        this._track(upstream);
        upstream.on('data', data => client.write(data));
        upstream.on('close', () => client.destroy());
        client.on('close', () => upstream.destroy());

        let pending = Buffer.alloc(0);
        client.on('data', data => {
            pending = Buffer.concat([pending, data]);
            while (pending.length >= FRAME_HEADER_BYTES) {
                const size = pending.readInt32BE(0) + 4;
                if (pending.length < size) {
                    return;
                }
                const frame = pending.subarray(0, size);
                pending = pending.subarray(size);
                if (frame.readInt16BE(4) === PRODUCE_API_KEY) {
                    if (this._holdProduce) {
                        continue;
                    }
                }
                upstream.write(frame);
            }
        });
    }
}

module.exports = HoldingProxy;
