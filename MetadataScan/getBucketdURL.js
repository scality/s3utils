const querystring = require('querystring');

/**
 * Get the URL of a bucketd request on a bucket or an object
 *
 * @param {string} hostPort - bucketd "host:port"
 * @param {object} params - request parameters
 * @param {string} params.bucket - bucket name
 * @param {string} [params.key] - object key
 * @param {string|number} [params.*] - any other parameter is passed
 * as is in the query string
 * @return {string} - URL
 */
function getBucketdURL(hostPort, params) {
    const { bucket, key, ...queryParams } = params;
    let url = `http://${hostPort}/default/bucket/${bucket}`;
    if (key !== undefined) {
        url += `/${encodeURIComponent(key)}`;
    }
    const query = querystring.stringify(queryParams);
    return query ? `${url}?${query}` : url;
}

module.exports = getBucketdURL;
