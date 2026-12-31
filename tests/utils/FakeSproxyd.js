const http = require('http');

const DEFAULT_ALIAS = 'arc';

/**
 * Minimal fake sproxyd server, implementing what is needed to check
 * the existence of sproxyd keys:
 *
 * - GET /.conf returns one ring driver per alias of "aliases", by
 *   default the single "arc" alias
 *
 * - HEAD /<alias>/<key> of any of these aliases returns 200, unless the key is registered as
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
        this.aliases = [DEFAULT_ALIAS];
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
            return this.onHeldRequest(req, res);
        }
        if (req.method === 'GET' && req.url === '/.conf') {
            res.writeHead(this.confStatus, { 'Content-Type': 'application/json' });
            const conf = { general: { port: this.server.address().port } };
            for (const [i, alias] of this.aliases.entries()) {
                conf[`ring_driver:${i}`] = { alias };
            }
            conf[`ring_driver:${this.aliases.length}`] = { type: 'undef' };
            return res.end(JSON.stringify(conf));
        }
        const [, alias, key] = req.url.split('/');
        if (req.method === 'HEAD' && this.aliases.includes(alias) && key) {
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
     * Alias of the first ring driver, the only one by default
     *
     * @return {string} - ring driver alias
     */
    get alias() {
        return this.aliases[0];
    }

    /**
     * Hold HEAD requests without responding, until reset() or stop()
     * is called, to keep them in flight
     *
     * @param {function} [onHeldRequest] - called with each held
     * request and its response, which it may send
     * @return {undefined}
     */
    holdRequests(onHeldRequest = () => {}) {
        this.onHeldRequest = onHeldRequest;
    }

    /**
     * Reset the fake behavior: a single ring driver with the default
     * alias, all keys exist, /.conf succeeds,
     * requests are not held anymore and the recorded requests are
     * cleared
     *
     * @return {undefined}
     */
    reset() {
        this.aliases = [DEFAULT_ALIAS];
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
