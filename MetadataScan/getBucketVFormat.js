const async = require('async');

const getJSON = require('./getJSON');

/**
 * Get the versioning key format of a bucket from the admin API of the
 * leader of its raft session, as bucketd does not serve it
 *
 * @param {object} requestOptions - request options, see httpRequest()
 * @param {string} bucketdHostport - bucketd "host:port"
 * @param {string} bucket - bucket name
 * @param {function} cb - callback(err, vFormat): vFormat is one of
 * versioning.VersioningConstants.BucketVersioningKeyFormat values, e.g.
 * "v0" or "v1"; err.bucketNotFound is true if the bucket does not
 * exist
 * @return {undefined}
 */
function getBucketVFormat(requestOptions, bucketdHostport, bucket, cb) {
    return async.waterfall(
        [
            next => getJSON(requestOptions, `http://${bucketdHostport}/_/buckets/${bucket}/id`, next),
            (raftSessionId, next) =>
                getJSON(requestOptions, `http://${bucketdHostport}/_/raft_sessions/${raftSessionId}/info`, next),
            (info, next) => {
                if (!info.leader) {
                    return next(new Error('bucketd is not connected to the raft session leader'));
                }
                const { host, adminPort } = info.leader;
                return getJSON(requestOptions, `http://${host}:${adminPort}/_/buckets/${bucket}/vFormat`, next);
            },
        ],
        (err, resp) => {
            if (err) {
                // bucketd and repd return the error name as status
                // message, a 404 may also mean an unknown route
                if (err.statusCode === 404 && err.statusMessage === 'DBNotFound') {
                    // eslint-disable-next-line no-param-reassign
                    err.bucketNotFound = true;
                }
                return cb(err);
            }
            return cb(null, resp.vFormat);
        },
    );
}

module.exports = getBucketVFormat;
