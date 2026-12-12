const http = require('http');

/**
 * Minimal fake sproxyd server, implementing what is needed to check
 * the existence of sproxyd keys:
 *
 * - GET /.conf returns the ring driver alias
 *
 * - HEAD /<alias>/<key> returns 200, unless the key is registered as
 *   missing (404), as unreadable (422, with a SCAL_RING_ECORRUPT ring
 *   status as the RING returns for a corrupted ARC key) or as failing
 *   (500, with a SCAL_RING_ERROR ring status), or requests are held
 *   (see holdRequests())
 *
 * All received requests are recorded in "requests", as
 * "<method> <url>" strings.
 */
class FakeSproxyd {
    constructor() {
        this.alias = 'arc';
        this.missingKeys = new Set();
        this.unreadableKeys = new Set();
        this.failingKeys = new Set();
        this.confStatus = 200;
        this.requests = [];
        this.onHeldRequest = null;
        this.heldResponses = [];
        this.server = http.createServer((req, res) => this._handleRequest(req, res));
    }

    _handleRequest(req, res) {
        this.requests.push(`${req.method} ${req.url}`);
        if (this.onHeldRequest && req.method === 'HEAD') {
            this.heldResponses.push(res);
            return this.onHeldRequest(req);
        }
        if (req.method === 'GET' && req.url === '/.conf') {
            res.writeHead(this.confStatus, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({ 'ring_driver:0': { alias: this.alias } }));
        }
        const prefix = `/${this.alias}/`;
        if (req.method === 'HEAD' && req.url.startsWith(prefix)) {
            const key = req.url.slice(prefix.length);
            if (this.missingKeys.has(key)) {
                res.writeHead(404);
            } else if (this.unreadableKeys.has(key)) {
                res.writeHead(422, { 'X-Scal-Ring-Status': 'SCAL_RING_ECORRUPT' });
            } else if (this.failingKeys.has(key)) {
                res.writeHead(500, { 'X-Scal-Ring-Status': 'SCAL_RING_ERROR' });
            } else {
                res.writeHead(200);
            }
            return res.end();
        }
        res.writeHead(400);
        return res.end();
    }

    /**
     * Hold HEAD requests without responding, until reset() or stop()
     * is called, to keep them in flight
     *
     * @param {function} [onHeldRequest] - called with each held
     * request
     * @return {undefined}
     */
    holdRequests(onHeldRequest = () => {}) {
        this.onHeldRequest = onHeldRequest;
    }

    /**
     * Reset the fake behavior: all keys exist, /.conf succeeds,
     * requests are not held anymore and the recorded requests are
     * cleared
     *
     * @return {undefined}
     */
    reset() {
        this.missingKeys.clear();
        this.unreadableKeys.clear();
        this.failingKeys.clear();
        this.confStatus = 200;
        this.requests = [];
        this.onHeldRequest = null;
        for (const res of this.heldResponses) {
            res.destroy();
        }
        this.heldResponses = [];
    }

    /**
     * Start listening on a random port
     *
     * @return {Promise<string>} - resolves with the "host:port" the
     * server is listening on
     */
    start() {
        return new Promise(resolve => {
            this.server.listen(0, '127.0.0.1', () => {
                resolve(`127.0.0.1:${this.server.address().port}`);
            });
        });
    }

    /**
     * Stop the server
     *
     * @return {Promise<undefined>} - resolves when stopped
     */
    stop() {
        this.server.closeAllConnections();
        return new Promise(resolve => this.server.close(() => resolve()));
    }
}

module.exports = FakeSproxyd;
