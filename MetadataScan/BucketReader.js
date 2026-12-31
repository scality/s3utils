const async = require('async');
const { versioning } = require('arsenal');

const AbortedError = require('../utils/AbortedError');
const httpRequest = require('../utils/httpRequest');
const getBucketdURL = require('./getBucketdURL');
const getJSON = require('./getJSON');
const { parseKey } = require('./versionedKeys');

const { BucketVersioningKeyFormat, DbPrefixes } = versioning.VersioningConstants;

// maximum number of keys returned by bucketd in a listing
const MAX_LISTING_LIMIT = 10000;

// see async.retry()
const RETRY_OPTIONS = {
    times: 100,
    interval: 5000,
};

/**
 * Error returned when a bucket does not exist or no longer exists
 */
class BucketDeletedError extends Error {}

/**
 * Tell whether a request may succeed if sent again
 *
 * @param {Error} err - request error
 * @return {boolean} - false if the scan is aborted, the bucket does not
 * exist or the route is not served
 */
function isRetryable(err) {
    return !(err instanceof AbortedError) && !(err instanceof BucketDeletedError) && err.statusCode !== 404;
}

/**
 * Get the first possible key after all keys with a prefix
 *
 * @param {string} prefix - prefix, ending with an ASCII character
 * @return {string} - key
 */
function getPrefixEnd(prefix) {
    return prefix.slice(0, -1) + String.fromCharCode(prefix.charCodeAt(prefix.length - 1) + 1);
}

/**
 * Convert a range of keys to a range of database keys
 *
 * @param {object} range - range of keys, see BucketReader.listEntries()
 * @param {string} dbPrefix - prefix of the database keys, may be empty
 * @return {object} - range of database keys
 */
function getDbRange(range, dbPrefix) {
    if (!dbPrefix) {
        return range;
    }
    const dbRange = { gte: dbPrefix, lt: getPrefixEnd(dbPrefix) };
    if (range.gt !== undefined) {
        delete dbRange.gte;
    }
    for (const [bound, key] of Object.entries(range)) {
        dbRange[bound] = `${dbPrefix}${key}`;
    }
    return dbRange;
}

/**
 * Sends the bucketd requests reading the buckets to scan
 *
 * Its methods hide the differences between the database keys of the
 * versioning key formats: keys are those of the v0 format, without
 * database prefix, see parseKey().
 *
 * Requests return an AbortedError if they are aborted.
 */
class BucketReader {
    /**
     * @param {string} hostport - bucketd "host:port"
     * @param {object} requestOptions - request options, see
     * httpRequest()
     * @param {number} listingLimit - number of keys to list at a time,
     * limited to MAX_LISTING_LIMIT
     * @param {object} [retryOptions] - "times" and "interval" options of
     * async.retry()
     */
    constructor(hostport, requestOptions, listingLimit, retryOptions = RETRY_OPTIONS) {
        this._hostport = hostport;
        this._requestOptions = requestOptions;
        this._listingLimit = Math.min(listingLimit, MAX_LISTING_LIMIT);
        this._retryOptions = { ...retryOptions, errorFilter: isRetryable };
    }

    /**
     * Get the versioning key format of a bucket, retrying on errors
     *
     * @param {string} bucket - bucket name
     * @param {function} cb - callback(err, vFormat): err is a
     * BucketDeletedError if the bucket does not exist; vFormat is one of
     * versioning.VersioningConstants.BucketVersioningKeyFormat values,
     * e.g. "v0" or "v1"
     * @return {undefined}
     */
    getVFormat(bucket, cb) {
        async.retry(this._retryOptions, done => this._requestVFormat(bucket, done), cb);
    }

    /**
     * Request the versioning key format of a bucket from the admin API of
     * the leader of its raft session, as bucketd does not serve it
     *
     * @param {string} bucket - bucket name
     * @param {function} cb - see getVFormat()
     * @return {undefined}
     */
    _requestVFormat(bucket, cb) {
        const bucketdURL = `http://${this._hostport}/_`;
        async.waterfall(
            [
                next => getJSON(this._requestOptions, `${bucketdURL}/buckets/${bucket}/id`, next),
                (raftSessionId, next) =>
                    getJSON(this._requestOptions, `${bucketdURL}/raft_sessions/${raftSessionId}/info`, next),
                (info, next) => {
                    if (!info.leader) {
                        return next(new Error('bucketd is not connected to the raft session leader'));
                    }
                    const { host, adminPort } = info.leader;
                    return getJSON(
                        this._requestOptions,
                        `http://${host}:${adminPort}/_/buckets/${bucket}/vFormat`,
                        next,
                    );
                },
            ],
            (err, resp) => {
                if (err) {
                    // bucketd and repd return the error name as status
                    // message, a 404 may also mean an unknown route
                    const isBucketDeleted = err.statusCode === 404 && err.statusMessage === 'DBNotFound';
                    return cb(isBucketDeleted ? new BucketDeletedError(`bucket ${bucket} does not exist`) : err);
                }
                return cb(null, resp.vFormat);
            },
        );
    }

    /**
     * List the entries of a bucket, retrying on errors
     *
     * In v1 format, only master keys are listed.
     *
     * @param {string} bucket - bucket name
     * @param {object} params - listing parameters
     * @param {string} params.vFormat - versioning key format of the
     * bucket, see getVFormat()
     * @param {number} [params.maxKeys] - number of keys to list, defaults
     * to the listing limit
     * @param {string} [params.gt] - range of keys to list, along with
     * "gte", "lt" and "lte", defaults to the whole bucket
     * @param {function} cb - callback(err, { entries, isTruncated, lastKey }):
     * err is a BucketDeletedError if the bucket does not exist; entries
     * are { objectKey, versionId, value } objects, see parseKey();
     * isTruncated is true if there may be more entries, after lastKey
     * @return {undefined}
     */
    listEntries(bucket, params, cb) {
        const { vFormat, maxKeys = this._listingLimit, ...range } = params;
        const dbPrefix = vFormat === BucketVersioningKeyFormat.v1 ? DbPrefixes.Master : '';
        const url = getBucketdURL(this._hostport, {
            bucket,
            listingType: 'Basic',
            maxKeys,
            ...getDbRange(range, dbPrefix),
        });
        async.retry(
            this._retryOptions,
            done =>
                getJSON(this._requestOptions, url, (err, dbEntries) => {
                    if (err) {
                        return done(
                            err.statusCode === 404 ? new BucketDeletedError(`bucket ${bucket} was deleted`) : err,
                        );
                    }
                    const listed = dbEntries.map(({ key, value }) => ({ key: key.slice(dbPrefix.length), value }));
                    return done(null, {
                        entries: listed
                            .filter(({ key }) => !key.startsWith(DbPrefixes.Replay))
                            .map(({ key, value }) => ({ ...parseKey(key), value })),
                        // "Basic" listings do not tell if they are truncated
                        isTruncated: listed.length > 0 && listed.length >= maxKeys,
                        lastKey: listed.length > 0 ? listed[listed.length - 1].key : undefined,
                    });
                }),
            cb,
        );
    }

    /**
     * Get the raw metadata blob of an object
     *
     * @param {string} bucket - bucket name
     * @param {object} version - object version, as { objectKey, versionId },
     * see parseKey()
     * @param {function} cb - callback(err, value): err.statusCode is the
     * returned status code if it is not 200; value is the metadata blob
     * as stored, not parsed, as it may not be valid JSON
     * @return {undefined}
     */
    getObjectMetadata(bucket, { objectKey, versionId }, cb) {
        // versions are requested by version ID, as their database key
        // depends on the versioning key format of the bucket
        const url = getBucketdURL(this._hostport, {
            bucket,
            key: objectKey,
            ...(versionId !== undefined && { versionId }),
        });
        httpRequest('GET', url, this._requestOptions, (err, res) => {
            if (err) {
                return cb(err);
            }
            if (res.statusCode !== 200) {
                const statusErr = new Error(`GET ${url} returned status ${res.statusCode}`);
                statusErr.statusCode = res.statusCode;
                return cb(statusErr);
            }
            return cb(null, res.body);
        });
    }
}

module.exports = {
    BucketReader,
    BucketDeletedError,
};
