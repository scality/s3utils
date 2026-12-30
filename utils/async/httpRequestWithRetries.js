const async = require('async');
const { http: httpArsn } = require('httpagent');
const werelogs = require('werelogs');

const AbortedError = require('../AbortedError');
const httpRequest = require('./httpRequest');

const log = new werelogs.Logger('s3utils:httpRequestWithRetries');

const defaultAgent = new httpArsn.Agent({
    keepAlive: true,
});

/**
 * Same as httpRequest(), but a 5xx response is a failure, and failed
 * requests can be retried
 *
 * @param {string} method - HTTP method (e.g. 'GET', 'DELETE')
 * @param {string} url - full URL to request
 * @param {object} [options] - options of httpRequest(), and:
 * @param {http.Agent|https.Agent} [options.agent] - defaults to a
 *   keep-alive HTTP agent: HTTPS requests need their own agent
 * @param {object} [options.retry] - if provided, failed requests are retried
 *   via async.retry with these params (e.g. { times: 100, interval: 5000 });
 *   both network errors and 5xx responses are treated as retryable failures,
 *   but not requests aborted by the signal
 * @returns {Promise<http.IncomingMessage>} response object with body in res.body
 */
function httpRequestWithRetries(method, url, { retry, ...options } = {}) {
    async function attempt() {
        log.trace('sending HTTP request', { method, url });
        const res = await httpRequest(method, url, { agent: defaultAgent, ...options });
        log.trace('received HTTP response', { method, url, statusCode: res.statusCode });
        if (res.statusCode >= 500) {
            throw new Error(`${method} ${url} returned status ${res.statusCode}`);
        }
        return res;
    }

    if (retry) {
        return async.retry({ errorFilter: err => !(err instanceof AbortedError), ...retry }, attempt);
    }
    return attempt();
}

module.exports = httpRequestWithRetries;
