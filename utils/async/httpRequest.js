const http = require('http');
const https = require('https');

const AbortedError = require('../AbortedError');

/**
 * Add context to an error, keeping its code, e.g. "ECONNREFUSED"
 *
 * @param {string} message - message to prepend
 * @param {Error} err - original error
 * @return {Error} - error with context
 */
function wrapError(message, err) {
    const wrappedErr = new Error(`${message}: ${err.message}`, { cause: err });
    wrappedErr.code = err.code;
    return wrappedErr;
}

/**
 * Send an HTTP or HTTPS request and read its response body, whatever
 * the response status
 *
 * @param {string} method - HTTP method
 * @param {string} url - request URL
 * @param {object} [options] - request options
 * @param {http.Agent|https.Agent} [options.agent] - agent, whose
 * protocol takes precedence over the one of the URL
 * @param {AbortSignal} [options.signal] - signal aborting the request
 * @param {object} [options.headers] - request headers
 * @param {string|Buffer} [options.body] - request body
 * @return {Promise<http.IncomingMessage>} - response, with its body as
 * a string in res.body, except for HEAD requests
 * @throws {AbortedError} - if the request got aborted by the signal
 */
async function httpRequest(method, url, { agent, signal, headers, body } = {}) {
    const urlObj = new URL(url);
    const { protocol } = agent || urlObj;
    const transport = protocol === 'https:' ? https : http;
    try {
        return await new Promise((resolve, reject) => {
            const req = transport.request(
                {
                    hostname: urlObj.hostname,
                    port: urlObj.port,
                    path: `${urlObj.pathname}${urlObj.search}`,
                    method,
                    agent,
                    signal,
                    headers,
                },
                res => {
                    if (method === 'HEAD') {
                        resolve(res);
                        return;
                    }
                    const chunks = [];
                    res.on('data', chunk => chunks.push(chunk));
                    res.once('end', () => {
                        // decode the whole body at once, as chunks may
                        // split multi-byte characters
                        // eslint-disable-next-line no-param-reassign
                        res.body = Buffer.concat(chunks).toString();
                        resolve(res);
                    });
                    res.once('error', err =>
                        reject(wrapError(`error reading response from HTTP request to ${url}`, err)),
                    );
                },
            );
            req.once('error', err => reject(wrapError(`error sending HTTP request to ${url}`, err)));
            req.end(body || undefined);
        });
    } catch (err) {
        if (signal && signal.aborted) {
            throw new AbortedError();
        }
        throw err;
    }
}

module.exports = httpRequest;
