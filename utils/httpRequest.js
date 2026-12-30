const { callbackify } = require('util');

const httpRequest = require('./async/httpRequest');

/**
 * Callback version of the async httpRequest()
 *
 * @param {string} method - HTTP method
 * @param {string} url - request URL
 * @param {object} options - request options, see the async version
 * @param {function} cb - callback(err, res)
 * @return {undefined}
 */
module.exports = callbackify(httpRequest);
