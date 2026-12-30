const http = require('http');
const { URL } = require('url');

const { jsutil } = require('@scality/arsenal');

const AbortedError = require('./AbortedError');

/**
 * Send an HTTP request and read its response body
 *
 * @param {object} options - request options
 * @param {http.Agent} options.agent - HTTP agent
 * @param {AbortSignal} [options.signal] - signal aborting the request
 * @param {string} method - HTTP method
 * @param {string} url - request URL
 * @param {function} cb - callback(err, res): err is an AbortedError
 * if the request got aborted by the signal; res.body holds the
 * response body, except for HEAD requests
 * @return {undefined}
 */
function httpRequest({ agent, signal }, method, url, cb) {
    const cbOnce = jsutil.once((err, res) => {
        if (err && signal && signal.aborted) {
            return cb(new AbortedError());
        }
        return cb(err, res);
    });
    const urlObj = new URL(url);
    const req = http.request(
        {
            hostname: urlObj.hostname,
            port: urlObj.port,
            path: `${urlObj.pathname}${urlObj.search}`,
            method,
            agent,
            signal,
        },
        res => {
            if (method === 'HEAD') {
                return cbOnce(null, res);
            }
            const chunks = [];
            res.on('data', chunk => chunks.push(chunk));
            res.once('end', () => {
                const body = chunks.join('');
                // eslint-disable-next-line no-param-reassign
                res.body = body;
                return cbOnce(null, res);
            });
            res.once('error', err =>
                cbOnce(new Error(`error reading response from HTTP request to ${url}: ${err.message}`)),
            );
            return undefined;
        },
    );
    req.once('error', err => cbOnce(new Error(`error sending HTTP request to ${url}: ${err.message}`)));
    req.end();
}

module.exports = httpRequest;
