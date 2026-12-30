const httpRequest = require('../utils/httpRequest');

/**
 * Send a GET request and parse its JSON response body
 *
 * @param {object} requestOptions - request options, see httpRequest()
 * @param {string} url - request URL
 * @param {function} cb - callback(err, resp): err is set if the
 * request failed, did not return 200 (then err.statusCode and
 * err.statusMessage are the returned status code and message) or
 * returned invalid JSON; resp is the parsed body
 * @return {undefined}
 */
function getJSON(requestOptions, url, cb) {
    httpRequest('GET', url, requestOptions, (err, res) => {
        if (err) {
            return cb(err);
        }
        if (res.statusCode !== 200) {
            const statusErr = new Error(`GET ${url} returned status ${res.statusCode}`);
            statusErr.statusCode = res.statusCode;
            statusErr.statusMessage = res.statusMessage;
            return cb(statusErr);
        }
        let resp;
        try {
            resp = JSON.parse(res.body);
        } catch (parseErr) {
            return cb(new Error(`GET ${url} returned invalid JSON: ${parseErr.message}`));
        }
        return cb(null, resp);
    });
}

module.exports = getJSON;
