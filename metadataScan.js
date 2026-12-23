/* eslint-disable no-console */
// the scan context "ctx" is designed to be updated by scan functions
/* eslint no-param-reassign: ["warn", { "props": true, "ignorePropertyModificationsFor": ["ctx"] }] */
const os = require('os');
const { http: httpArsn } = require('httpagent');
const async = require('async');
const jsonStream = require('JSONStream');

const { jsutil, versioning } = require('arsenal');
const { Logger } = require('werelogs');

const getObjectURL = require('./MetadataScan/getObjectURL');
const getBucketdURL = require('./MetadataScan/getBucketdURL');
const FindDuplicateSproxydKeys = require('./MetadataScan/FindDuplicateSproxydKeys');
const validateLocations = require('./MetadataScan/validateLocations');
const { parseMetadata, hasTrailingWhitespace, isInfiniteVersionIdStub } = require('./MetadataScan/parseMetadata');
const AbortedError = require('./MetadataScan/AbortedError');
const httpRequest = require('./MetadataScan/httpRequest');
const getJSON = require('./MetadataScan/getJSON');
const getBucketVFormat = require('./MetadataScan/getBucketVFormat');
const { isInternalBucket, isMpuPart } = require('./MetadataScan/internalBuckets');
const createSproxydLocationResolver = require('./MetadataScan/createSproxydLocationResolver');
const getLocationConfig = require('./utils/locationConfig');
const BlockDigestsStream = require('./CompareRaftMembers/BlockDigestsStream');
const BlockDigestsStorage = require('./CompareRaftMembers/BlockDigestsStorage');
const { getConfig, OPTIONS_USAGE } = require('./MetadataScan/getConfig');
const { isHelpRequested } = require('./utils/parseOptions');

// To check duplicate sproxyd keys while coping with out-of-order
// checks due to concurrency as well as duplicate keys straddling
// across multiple versions, we need to maintain duplicate info for a
// window of versions that is not too small to be confident we can
// catch all cases.
const DUPLICATE_KEYS_WINDOW_SIZE = 10000;

// format of sproxyd keys: 160 bits in upper-case hexadecimal
const SPROXYD_KEY_REGEX = /^[0-9A-F]{40}$/;

// retries of the requests getting the keys of a bucket, see async.retry()
const RETRY_OPTIONS = {
    times: 100,
    interval: 5000,
};

/**
 * Kinds of issues a scan can find, in order of precedence: when
 * several kinds of issues are found, the exit code is the one of the
 * first matching entry
 *
 * Each entry has:
 * - logField: field reporting this issue in progress log lines, in
 *   each group of "issues"
 * - counters: scan status counters of this issue by log group:
 *   "objects", "mpuParts", or "internalEntries" for the entries of
 *   internal buckets other than MPU parts. Each entry belongs to a
 *   single group.
 * - exitCode: exit code of a completed scan that found this issue
 * - description: description of the issue for the usage text
 */
const SCAN_ISSUES = [
    {
        logField: 'missingKeys',
        counters: {
            objects: 'objectsWithMissingKeys',
            mpuParts: 'mpuPartsWithMissingKeys',
        },
        exitCode: 101,
        description: 'objects or MPU parts with missing sproxyd keys',
    },
    {
        logField: 'unreadableKeys',
        counters: {
            objects: 'objectsWithUnreadableKeys',
            mpuParts: 'mpuPartsWithUnreadableKeys',
        },
        exitCode: 106,
        description: 'objects or MPU parts with sproxyd keys unreadable by the RING (HTTP 422)',
    },
    {
        logField: 'truncatedMetadata',
        counters: {
            objects: 'objectsWithTruncatedMetadata',
            internalEntries: 'internalEntriesWithTruncatedMetadata',
            mpuParts: 'mpuPartsWithTruncatedMetadata',
        },
        exitCode: 108,
        description: 'objects or internal entries with truncated metadata (valid JSON up to its end)',
    },
    {
        logField: 'malformedMetadata',
        counters: {
            objects: 'objectsWithMalformedMetadata',
            internalEntries: 'internalEntriesWithMalformedMetadata',
            mpuParts: 'mpuPartsWithMalformedMetadata',
        },
        exitCode: 109,
        description:
            'objects or internal entries with malformed metadata ' +
            '(invalid JSON other than truncated, or not a JSON object)',
    },
    {
        logField: 'dupKeys',
        counters: {
            objects: 'objectsWithDupKeys',
        },
        exitCode: 102,
        description: 'objects sharing sproxyd keys with other objects',
    },
    {
        logField: 'emptyMetadata',
        counters: {
            objects: 'objectsWithEmptyMetadata',
            internalEntries: 'internalEntriesWithEmptyMetadata',
            mpuParts: 'mpuPartsWithEmptyMetadata',
        },
        exitCode: 104,
        description: 'objects or internal entries with empty metadata',
    },
    {
        logField: 'infiniteVersionIdStub',
        counters: {
            objects: 'objectsWithInfiniteVersionIdStub',
        },
        exitCode: 111,
        description: 'objects with metadata holding only an "infinite" version ID and "isNull"',
    },
    {
        logField: 'brokenMetadata',
        counters: {
            objects: 'objectsWithBrokenMetadata',
            mpuParts: 'mpuPartsWithBrokenMetadata',
        },
        exitCode: 105,
        description:
            'objects or MPU parts with broken metadata ' +
            '(missing or invalid content-length, location or sproxyd key)',
    },
    {
        logField: 'versionWithoutMaster',
        counters: {
            objects: 'objectsWithVersionWithoutMaster',
        },
        exitCode: 112,
        description: 'objects with versioned keys but no master key',
    },
    {
        logField: 'masterWithoutVersion',
        counters: {
            objects: 'objectsWithMasterWithoutVersion',
        },
        exitCode: 113,
        description: 'objects with a master key but no versioned key of its version',
    },
    {
        logField: 'masterNotLatest',
        counters: {
            objects: 'objectsWithMasterNotLatest',
        },
        exitCode: 114,
        description: 'objects with a master key not of their latest version',
    },
    {
        logField: 'nullMasterAndNullKey',
        counters: {
            objects: 'objectsWithNullMasterAndNullKey',
        },
        exitCode: 115,
        description: 'objects with a master key of a null version and a null key',
    },
    {
        logField: 'nonVersionedMasterAndVersions',
        counters: {
            objects: 'objectsWithNonVersionedMasterAndVersions',
        },
        exitCode: 116,
        description: 'objects with a non-versioned master key and versioned keys',
    },
    {
        logField: 'dupVersionIds',
        counters: {
            objects: 'objectsWithDupVersionIds',
        },
        exitCode: 107,
        description: 'objects with a duplicate "versionId" metadata field',
    },
    {
        logField: 'trailingWhitespace',
        counters: {
            objects: 'objectsWithTrailingWhitespace',
            internalEntries: 'internalEntriesWithTrailingWhitespace',
            mpuParts: 'mpuPartsWithTrailingWhitespace',
        },
        exitCode: 110,
        description: 'objects or internal entries with whitespace after the JSON object in their metadata',
    },
    {
        logField: 'unresolvedLocations',
        counters: {
            objects: 'objectsWithUnresolvedLocations',
            mpuParts: 'mpuPartsWithUnresolvedLocations',
        },
        exitCode: 117,
        description:
            'objects or MPU parts with sproxyd keys not checked, ' +
            'as their location is not in the location configuration',
    },
    {
        logField: 'locationTypeMismatch',
        counters: {
            objects: 'objectsWithLocationTypeMismatch',
            mpuParts: 'mpuPartsWithLocationTypeMismatch',
        },
        exitCode: 118,
        description:
            'objects or MPU parts with a location "dataStoreType" ' +
            'not matching its type in the location configuration',
    },
    {
        logField: 'errors',
        counters: {
            objects: 'objectsErrors',
            internalEntries: 'internalEntriesErrors',
            mpuParts: 'mpuPartsErrors',
        },
        exitCode: 103,
        description: 'objects or internal entries not fully checked because of errors',
    },
];

/**
 * Scan status counters updated by the checks of the versions of objects
 */
const OBJECT_COUNTERS = {
    scanned: 'objectsScanned',
    truncatedMetadata: 'objectsWithTruncatedMetadata',
    malformedMetadata: 'objectsWithMalformedMetadata',
    emptyMetadata: 'objectsWithEmptyMetadata',
    trailingWhitespace: 'objectsWithTrailingWhitespace',
    keysPerLocation: 'keysPerLocation',
    keysNotOnSproxyd: 'objectsWithKeysNotOnSproxyd',
    brokenMetadata: 'objectsWithBrokenMetadata',
    locationTypeMismatch: 'objectsWithLocationTypeMismatch',
    missingKeys: 'objectsWithMissingKeys',
    unreadableKeys: 'objectsWithUnreadableKeys',
    unresolvedLocations: 'objectsWithUnresolvedLocations',
    errors: 'objectsErrors',
    dupKeys: 'objectsWithDupKeys',
};

/**
 * Scan status counters updated by the checks of the entries of
 * internal buckets other than MPU parts
 */
const INTERNAL_ENTRY_COUNTERS = {
    scanned: 'internalEntriesScanned',
    truncatedMetadata: 'internalEntriesWithTruncatedMetadata',
    malformedMetadata: 'internalEntriesWithMalformedMetadata',
    emptyMetadata: 'internalEntriesWithEmptyMetadata',
    trailingWhitespace: 'internalEntriesWithTrailingWhitespace',
    errors: 'internalEntriesErrors',
};

/**
 * Scan status counters updated by the checks of MPU parts
 *
 * There is no "dupKeys" counter, as parts are not checked for
 * duplicate keys: an object shares the keys of the parts it was
 * completed from, if they are not deleted yet.
 */
const MPU_PART_COUNTERS = {
    scanned: 'mpuPartsScanned',
    truncatedMetadata: 'mpuPartsWithTruncatedMetadata',
    malformedMetadata: 'mpuPartsWithMalformedMetadata',
    emptyMetadata: 'mpuPartsWithEmptyMetadata',
    trailingWhitespace: 'mpuPartsWithTrailingWhitespace',
    keysPerLocation: 'mpuPartsKeysPerLocation',
    keysNotOnSproxyd: 'mpuPartsWithKeysNotOnSproxyd',
    brokenMetadata: 'mpuPartsWithBrokenMetadata',
    locationTypeMismatch: 'mpuPartsWithLocationTypeMismatch',
    missingKeys: 'mpuPartsWithMissingKeys',
    unreadableKeys: 'mpuPartsWithUnreadableKeys',
    unresolvedLocations: 'mpuPartsWithUnresolvedLocations',
    errors: 'mpuPartsErrors',
};

// usage text documenting the exit codes, in order of precedence for
// the codes of a completed scan, generated from SCAN_ISSUES
const EXIT_CODES_USAGE = [
    '  0\n      scan completed, no issue found',
    '  1\n      scan failed',
    ...SCAN_ISSUES.map(({ exitCode, description }) => `  ${exitCode}\n      found ${description}`),
    '  128 + signal number (e.g. 130 for SIGINT, 143 for SIGTERM)\n      scan interrupted, not complete',
].join('\n');

const USAGE = `
metadataScan.js

This script scans the metadata of objects in S3 buckets, and verifies
that:

1. sproxyd keys are unique across versions of the same object
2. object metadata is not an empty JSON object '{}'
3. object metadata is a valid JSON object, reporting apart metadata
   that is truncated (valid JSON up to its end)
4. object metadata has no whitespace after the JSON object, as can be
   added by a manual edit of the metadata
5. object metadata does not only hold an "infinite" version ID and
   "isNull", e.g. {"versionId":"99999999999999999999RG001  ","isNull":true}
6. objects with versioned keys have a master key
7. master keys of versions that are not null versions have a versioned
   key of their version ID, which is the latest version of the object,
   and master keys of null versions are of the latest version
8. master keys of null versions have no null key, as an object has at
   most one null version
9. master keys with no "versionId" have no versioned key nor null key

It can help to identify objects affected by one of S3C-2731, S3C-3778
(1), S3C-5987 (2), S3C-11340 (3), S3C-9356 (5) or S3C-9699 (6, 7).

With --check-missing-sproxyd-keys, it also verifies that all sproxyd
keys referenced by objects exist on the RING, which can help to
identify objects affected by the S3C-1959 bug.

The script can also be used to generate block digests from the listing
results as seen by the leader, for the purpose of finding
discrepancies between raft members, that can be caused by bugs like
S3C-5739.

The entries of internal buckets are not finished objects, so only some
checks apply to them, and they are counted apart: checks 2 to 4 for all
entries of "mpuShadowBucket<bucket>" buckets and "users..bucket", and
the checks of locations and sproxyd keys, except their uniqueness, for
MPU parts.

The versioning key format of each scanned bucket is fetched from the
admin API of the leader of its raft session, at the address reported
by bucketd. Like the listing, it is retried on errors, and the scan
fails if all attempts fail. Buckets not in the v0 format are listed
without their noncurrent versions, which are then not scanned.

Usage:
    node metadataScan.js [OPTIONS]

Each option can be set either as a command-line long option, or as an
equivalent environment variable: the command line takes precedence.
Boolean options are set on the command line with --option or
--no-option, and as environment variables with 1, true or yes, or 0,
false or no.

One of --buckets, --raft-sessions or --keys-from-stdin is mandatory.

Options:
${OPTIONS_USAGE}

Exit codes:

When the scan completes and finds several kinds of issues, the exit
code is the first one listed below that applies. The "completed scan"
log line gives the number of each kind of issue found.

${EXIT_CODES_USAGE}

Backward compatibility with the legacy script name:
  When invoked as "verifyBucketSproxydKeys.js", the check for missing
  sproxyd keys is enabled by default, and can be disabled by setting the
  NO_MISSING_KEY_CHECK environment variable to 1, true or yes.
`;

/**
 * Error caused by an invalid usage of the script, reported along
 * with the usage text
 */
class UsageError extends Error {}

/**
 * Error returned when the bucket being listed no longer exists: the
 * scan goes on with the next bucket
 */
class BucketDeletedError extends Error {}

/**
 * Get the scan status counters of all kinds of issues
 *
 * @return {string[]} - counter names
 */
function getIssueCounters() {
    return SCAN_ISSUES.flatMap(({ counters }) => Object.values(counters));
}

/**
 * Create the status of a scan, with all counters set to zero, except
 * the counters of sproxyd key checks when they are disabled, which
 * are left undefined
 *
 * @param {object} config - scan configuration, see getConfig()
 * @return {object} - scan status
 */
function createScanStatus(config) {
    const status = {
        objectsSkipped: 0,
        objectsScanned: 0,
        // objects with keys of locations not stored on sproxyd, which
        // are neither checked nor compared for duplicates
        objectsWithKeysNotOnSproxyd: 0,
        // number of keys of the scanned objects by "dataStoreName",
        // including keys that are not checked
        keysPerLocation: {},
        // entries of internal buckets, other than MPU parts
        internalEntriesScanned: 0,
        mpuPartsScanned: 0,
        // same as "objectsWithKeysNotOnSproxyd", for MPU parts
        mpuPartsWithKeysNotOnSproxyd: 0,
        // same as "keysPerLocation", for the keys of MPU parts
        mpuPartsKeysPerLocation: {},
        ...Object.fromEntries(getIssueCounters().map(counter => [counter, 0])),
        bucketInProgress: null,
        KeyMarker: '',
        bucketsDeleted: 0,
    };
    if (!config.checkMissingSproxydKeys) {
        // only updated by sproxyd key checks
        delete status.objectsWithMissingKeys;
        delete status.objectsWithUnreadableKeys;
        delete status.objectsWithUnresolvedLocations;
        delete status.mpuPartsWithMissingKeys;
        delete status.mpuPartsWithUnreadableKeys;
        delete status.mpuPartsWithUnresolvedLocations;
    }
    if (!config.locationConfigFile) {
        // only updated with a location configuration
        delete status.objectsWithLocationTypeMismatch;
        delete status.mpuPartsWithLocationTypeMismatch;
    }
    return status;
}

/**
 * Create the context holding the configuration and state of a scan
 *
 * @param {object} config - scan configuration, see getConfig()
 * @param {werelogs.Logger} log - logger
 * @param {stream.Readable} stdin - input stream of objects to scan,
 * used with the "keysFromStdin" option
 * @param {AbortSignal} [signal] - signal to abort the scan
 * @return {object} - scan context, passed to all scan functions
 */
function createScanContext(config, log, stdin, signal) {
    const httpAgent = new httpArsn.Agent({
        keepAlive: true,
    });
    const ctx = {
        config,
        log,
        stdin,
        signal,
        httpAgent,
        // options passed to httpRequest()
        requestOptions: { agent: httpAgent, signal },
        status: createScanStatus(config),
        remainingBuckets: config.buckets || [],
        // resolves the "dataStoreName" of a location to the sproxyd
        // ring driver to check its keys with, see
        // initSproxydLocationResolver()
        resolveSproxydLocation: undefined,
        // state of the bucket in progress, see createBucketState()
        bucketState: undefined,
        // number of null versions found stored both in a master key
        // and in a versioned key, only reported at the end of the scan
        nullVersionsWithVersionedKey: 0,
        // helper to detect duplicate sproxyd keys
        findDuplicateSproxydKeys: undefined,
        // digests stream, to create block digests from a stream of key/value pairs
        digestsStream: undefined,
        levelStream: undefined,
        // error writing the digests output, failing the scan
        digestsError: undefined,
    };
    if (config.listingDigestsOutputDir) {
        ctx.digestsStream = new BlockDigestsStream({ blockSize: config.listingDigestsBlockSize });
        ctx.levelStream = new BlockDigestsStorage({ levelPath: config.listingDigestsOutputDir });
        ctx.digestsStream.pipe(ctx.levelStream);
        // the scan fails with this error, see listBucketIter() and runScan()
        ctx.levelStream.on('error', err => {
            ctx.digestsError = err;
            ctx.digestsStream.destroy();
        });
    }
    return ctx;
}

/**
 * Create the state of a bucket scan, reset at the start of each bucket
 *
 * @param {string} [keyMarker] - key the bucket listing resumes from
 * @return {object} - bucket state, stored in ctx.bucketState
 */
function createBucketState(keyMarker) {
    return {
        // versioning key format of the bucket, unset if the bucket
        // does not exist, see fetchBucketVFormat()
        vFormat: undefined,
        // object key of the last listed master or versioned key, see
        // checkMasterListedFirst(). When resuming from a key, the keys
        // listed next may be versioned keys of the same object.
        lastObjectKey: keyMarker ? getObjectKey(keyMarker) : undefined,
        // master key waiting for its versioned key, as { key,
        // versionId, isNull, firstVersionListed }, see
        // checkPendingMaster()
        pendingMaster: null,
        // used to skip versions that have already been processed as master key
        lastMasterKey: undefined,
        lastMasterVersionId: undefined,
    };
}

/**
 * Restrict the buckets to scan and set the initial listing marker
 * from the FROM_URL option
 *
 * @param {object} ctx - scan context
 * @param {string} fromUrl - URL to resume from ("s3://bucket[/key]")
 * @return {undefined}
 * @throws {UsageError} - if the URL is invalid or its bucket is not
 * part of the buckets to scan
 */
function setupFromUrl(ctx, fromUrl) {
    if (!fromUrl.startsWith('s3://')) {
        throw new UsageError('FROM_URL must start with "s3://"');
    }
    const trimmed = fromUrl.slice(5);
    const sep = trimmed.indexOf('/');
    const bucket = sep !== -1 ? trimmed.slice(0, sep) : trimmed;
    const bucketIndex = ctx.remainingBuckets.indexOf(bucket);
    if (bucketIndex === -1) {
        throw new UsageError(
            `FROM_URL bucket ${bucket} ` +
                `${ctx.config.buckets ? 'is not in BUCKETS' : 'does not belong to RAFT_SESSIONS'}`,
        );
    }
    ctx.remainingBuckets = ctx.remainingBuckets.slice(bucketIndex);
    const encodedKey = trimmed.slice(bucket.length + 1);
    ctx.status.KeyMarker = decodeURI(encodedKey);
}

/**
 * Get the non-zero issue counters of a scan by log group, so that the
 * issues found stand out in the logs
 *
 * @param {object} scanStatus - scan status counters
 * @return {object} - e.g. { objects: { missingKeys: 1 } }, empty if no
 * issue was found
 */
function getFoundIssues(scanStatus) {
    const issues = {};
    for (const { logField, counters } of SCAN_ISSUES) {
        for (const [group, counter] of Object.entries(counters)) {
            if (scanStatus[counter]) {
                issues[group] = { ...issues[group], [logField]: scanStatus[counter] };
            }
        }
    }
    return issues;
}

/**
 * Log the scan status counters and current position
 *
 * @param {object} ctx - scan context, only "log", "config" and
 * "status" attributes are used
 * @param {string} message - log message
 * @return {undefined}
 */
function logProgress(ctx, message) {
    const { log, config, status } = ctx;
    log.info(message, {
        scanned: {
            objects: status.objectsScanned,
            internalEntries: status.internalEntriesScanned,
            mpuParts: status.mpuPartsScanned,
        },
        skipped: {
            objects: status.objectsSkipped,
        },
        withKeysNotOnSproxyd: {
            objects: status.objectsWithKeysNotOnSproxyd,
            mpuParts: status.mpuPartsWithKeysNotOnSproxyd,
        },
        keysPerLocation: {
            objects: status.keysPerLocation,
            mpuParts: status.mpuPartsKeysPerLocation,
        },
        // tells if no "missingKeys" means none found or not checked
        checkMissingSproxydKeys: Boolean(config.checkMissingSproxydKeys),
        issues: getFoundIssues(status),
        url: getObjectURL(status.bucketInProgress, status.KeyMarker),
    });
}

/**
 * Wrap a callback so that it gets called with an AbortedError if the
 * scan gets aborted before the operation completes
 *
 * @param {object} ctx - scan context
 * @param {function} stopOperation - called when the scan gets aborted
 * before completion, to stop the ongoing operation
 * @param {function} cb - callback(err, ...args): called once, with an
 * AbortedError if the scan got aborted, otherwise with the arguments
 * passed to the returned function
 * @return {function} - callback to invoke when the operation completes
 */
function abortableCallback(ctx, stopOperation, cb) {
    const { signal } = ctx;
    const done = jsutil.once((...args) => {
        if (signal) {
            signal.removeEventListener('abort', onAbort);
        }
        cb(...args);
    });
    function onAbort() {
        stopOperation();
        done(new AbortedError());
    }
    if (signal) {
        if (signal.aborted) {
            process.nextTick(onAbort);
        } else {
            signal.addEventListener('abort', onAbort, { once: true });
        }
    }
    return done;
}

/**
 * Wait for one of some events to be emitted, unless the scan gets
 * aborted first
 *
 * @param {object} ctx - scan context
 * @param {EventEmitter} emitter - emitter of the events
 * @param {string|string[]} events - event name(s) to wait for
 * @param {function} cb - callback(err): err is an AbortedError if
 * the scan got aborted before any of the events was emitted
 * @return {undefined}
 */
function waitForEvent(ctx, emitter, events, cb) {
    const eventNames = [].concat(events);
    const removeListeners = () => {
        for (const event of eventNames) {
            emitter.off(event, onEvent);
        }
    };
    const done = abortableCallback(ctx, removeListeners, cb);
    function onEvent() {
        removeListeners();
        done();
    }
    for (const event of eventNames) {
        emitter.on(event, onEvent);
    }
}

/**
 * Fetch the sproxyd configuration, if checking for missing sproxyd keys
 *
 * @param {object} ctx - scan context
 * @param {function} cb - callback(err, sproxydConf): sproxydConf is
 * null when sproxyd keys are not checked
 * @return {undefined}
 */
function fetchSproxydConf(ctx, cb) {
    const { config, requestOptions } = ctx;
    if (!config.checkMissingSproxydKeys) {
        return process.nextTick(cb, null, null);
    }
    return getJSON(requestOptions, `http://${config.sproxydHostport}/.conf`, cb);
}

/**
 * Set up the resolution of locations to sproxyd ring drivers, from the
 * location configuration file if given, and from the sproxyd
 * configuration when checking for missing sproxyd keys
 *
 * @param {object} ctx - scan context
 * @param {function} cb - callback(err)
 * @return {undefined}
 */
function initSproxydLocationResolver(ctx, cb) {
    const { config, log } = ctx;
    let locationConfig = null;
    if (config.locationConfigFile) {
        locationConfig = getLocationConfig(log, config.locationConfigFile);
        if (!locationConfig) {
            return process.nextTick(
                cb,
                new Error(`location configuration file ${config.locationConfigFile} is missing or is not valid JSON`),
            );
        }
    }
    return fetchSproxydConf(ctx, (err, sproxydConf) => {
        if (err) {
            return cb(err);
        }
        try {
            ctx.resolveSproxydLocation = createSproxydLocationResolver(sproxydConf, locationConfig);
        } catch (resolverErr) {
            return cb(resolverErr);
        }
        return cb();
    });
}

function raftSessionsToBuckets(ctx, cb) {
    if (!ctx.config.raftSessions) {
        return cb();
    }
    const rsList = ctx.config.raftSessions;
    return async.each(
        rsList,
        (rs, done) => {
            const url = `http://${ctx.config.bucketdHostport}/_/raft_sessions/${rs}/bucket`;
            getJSON(ctx.requestOptions, url, (err, resp) => {
                if (err) {
                    return done(err);
                }
                ctx.remainingBuckets = ctx.remainingBuckets.concat(resp);
                return done();
            });
        },
        cb,
    );
}

/**
 * Fetch the raw metadata blob of an object from bucketd
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {string} objectKey - object key, may be a versioned key
 * @param {function} cb - callback(err, value): value is the metadata
 * blob as stored, not parsed, as it may not be valid JSON
 * @return {undefined}
 */
function fetchObjectMetadata(ctx, bucket, objectKey, cb) {
    const url = getBucketdURL(ctx.config.bucketdHostport, {
        Bucket: bucket,
        Key: objectKey,
    });
    httpRequest(ctx.requestOptions, 'GET', url, (err, res) => {
        if (err) {
            return cb(err);
        }
        if (res.statusCode !== 200) {
            return cb(new Error(`GET ${url} returned status ${res.statusCode}`));
        }
        return cb(null, res.body);
    });
}

/**
 * Get the scan status counters to update for an entry
 *
 * @param {string} bucket - bucket name
 * @param {string} key - entry key
 * @return {object} - names of the scan status counters
 */
function getEntryCounters(bucket, key) {
    if (!isInternalBucket(bucket)) {
        return OBJECT_COUNTERS;
    }
    return isMpuPart(bucket, key) ? MPU_PART_COUNTERS : INTERNAL_ENTRY_COUNTERS;
}

/**
 * Parse the metadata blob of a stored entry, reporting it if it is
 * truncated or malformed, counted as scanned
 *
 * @param {object} ctx - scan context
 * @param {string} objectUrl - URL of the entry
 * @param {string} value - metadata blob
 * @param {object} counters - names of the scan status counters to
 * update, see OBJECT_COUNTERS
 * @return {object|null} - parsed metadata, or null if reported
 */
function parseEntryMetadata(ctx, objectUrl, value, counters) {
    const { log, status } = ctx;
    const { md, error, truncated } = parseMetadata(value);
    if (!error) {
        return md;
    }
    log.error(truncated ? 'object with truncated metadata found' : 'object with malformed metadata found', {
        objectUrl,
        metadataSize: Buffer.byteLength(value),
        error: { message: error.message },
    });
    status[counters.scanned] += 1;
    status[truncated ? counters.truncatedMetadata : counters.malformedMetadata] += 1;
    return null;
}

/**
 * Run the checks of a metadata blob that apply to any stored entry,
 * including those of internal buckets: report trailing whitespace, and
 * an empty JSON object, counted as scanned
 *
 * @param {object} ctx - scan context
 * @param {string} objectUrl - URL of the entry
 * @param {string} value - metadata blob, a valid JSON object
 * @param {object} counters - names of the scan status counters to
 * update, see OBJECT_COUNTERS
 * @return {boolean} - true if the entry is to be checked further,
 * false if its metadata is empty
 */
function checkMetadataBlob(ctx, objectUrl, value, counters) {
    const { log, status } = ctx;
    if (hasTrailingWhitespace(value)) {
        log.error('object with trailing whitespace in metadata found', {
            objectUrl,
        });
        status[counters.trailingWhitespace] += 1;
    }
    if (value === '{}') {
        log.error('object with empty metadata found', {
            objectUrl,
        });
        status[counters.scanned] += 1;
        status[counters.emptyMetadata] += 1;
        return false;
    }
    return true;
}

/**
 * Replace the parsed version ID of a master key whose metadata has
 * more than one "versionId" field, which is the last one, with the
 * first one, assumed legit, to allow correct skipping of version keys
 *
 * @param {string} value - metadata blob
 * @param {object} md - parsed metadata, updated with the first
 * version ID if there are several
 * @return {string[]} - version IDs found in the metadata blob
 */
function keepFirstVersionId(value, md) {
    const versionIds = Array.from(value.matchAll(/"versionId":"([^"]*)"/g), match => match[1]);
    if (versionIds.length > 1) {
        // eslint-disable-next-line no-param-reassign
        md.versionId = versionIds[0];
    }
    return versionIds;
}

/**
 * Report a master key whose metadata has more than one "versionId"
 * field, if it does, and keep the first one, see keepFirstVersionId():
 * the object is otherwise scanned normally
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {string} key - master key
 * @param {string} value - metadata blob
 * @param {object} md - parsed metadata, updated with the first
 * version ID if there are several
 * @return {undefined}
 */
function reportDupVersionIds(ctx, bucket, key, value, md) {
    const versionIds = keepFirstVersionId(value, md);
    if (versionIds.length > 1) {
        ctx.log.error('object master metadata with duplicate "versionId" field found', {
            objectUrl: getObjectURL(bucket, key),
            firstVersionId: versionIds[0],
            versionedKeyUrl: getObjectURL(bucket, `${key}\0${versionIds[0]}`),
        });
        ctx.status.objectsWithDupVersionIds += 1;
    }
}

/**
 * Run the sanity checks that apply to the metadata of any stored
 * entry, reporting the issues found
 *
 * Called on each stored entry, including versioned keys otherwise
 * skipped as already processed with their master key, as each may
 * have been edited. Listing entries whose location may have been
 * trimmed are checked from their fetched metadata instead, unless
 * skipped.
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {string} key - object key, may be a versioned key
 * @param {string} value - metadata blob, a valid JSON object
 * @param {object} md - parsed metadata, as returned by parseMetadata(),
 * updated with the first version ID of a master key if there are several
 * @return {boolean} - true if the object version is to be checked
 * further, false if it was reported and counted as scanned. For a
 * master key, the version ID cannot then be known: its versioned key,
 * if any, is scanned on its own
 */
function checkMetadata(ctx, bucket, key, value, md) {
    const objectUrl = getObjectURL(bucket, key);
    if (!checkMetadataBlob(ctx, objectUrl, value, OBJECT_COUNTERS)) {
        return false;
    }
    if (isInfiniteVersionIdStub(md)) {
        ctx.log.error('object with only an infinite version ID and isNull in metadata found', {
            objectUrl,
            versionId: md.versionId,
        });
        ctx.status.objectsScanned += 1;
        ctx.status.objectsWithInfiniteVersionIdStub += 1;
        return false;
    }
    if (!key.includes('\0')) {
        reportDupVersionIds(ctx, bucket, key, value, md);
    }
    return true;
}

/**
 * Normalize the entries of a locations array: metadata written
 * before md-model-version 2 stores each location as a bare sproxyd
 * key string, which belongs to the legacy "sproxyd" location
 *
 * @param {Array} locations - locations array from metadata, not
 * modified as the listing digests need the original metadata
 * @return {object[]} - location objects, with at least a "key" and,
 * for bare string entries, a "dataStoreName" attribute
 */
function normalizeLocations(locations) {
    return locations.map(loc => (typeof loc === 'string' ? { key: loc, dataStoreName: 'sproxyd' } : loc));
}

/**
 * Check the locations of an object version or MPU part, and the
 * existence of its sproxyd keys if enabled
 *
 * @param {object} ctx - scan context
 * @param {string} objectUrl - URL of the object version
 * @param {Array} mdLocations - locations array from metadata
 * @param {object} counters - names of the scan status counters to
 * update, see OBJECT_COUNTERS. Without a "dupKeys" counter, keys are
 * not checked for duplicates.
 * @param {function} cb - callback(err): err is only an AbortedError
 * @return {undefined}
 */
function checkSproxydKeys(ctx, objectUrl, mdLocations, counters, cb) {
    const { config, log, status } = ctx;
    if (!validateLocations(objectUrl, mdLocations)) {
        status[counters.scanned] += 1;
        status[counters.brokenMetadata] += 1;
        if (counters.dupKeys) {
            ctx.findDuplicateSproxydKeys.skipVersion();
        }
        return process.nextTick(cb);
    }
    const allLocations = normalizeLocations(mdLocations);
    // locations whose key is on sproxyd or unresolved
    const locations = [];
    let keyNotOnSproxyd = false;
    let locationInvalid = false;
    let locationTypeMismatch = false;
    for (const loc of allLocations) {
        const locationInfo = {
            objectUrl,
            key: loc.key,
            dataStoreName: loc.dataStoreName,
            dataStoreType: loc.dataStoreType,
        };
        if (!loc.dataStoreName) {
            log.error('location without "dataStoreName"', locationInfo);
            locationInvalid = true;
            continue;
        }
        const resolution = ctx.resolveSproxydLocation(loc);
        // the location type in the location configuration takes
        // precedence over the one of the object location
        if (loc.dataStoreType && resolution.dataStoreType && loc.dataStoreType !== resolution.dataStoreType) {
            log.error('location type not matching the location configuration', {
                ...locationInfo,
                configuredDataStoreType: resolution.dataStoreType,
            });
            locationTypeMismatch = true;
        }
        if (resolution.kind === 'sproxyd' && !SPROXYD_KEY_REGEX.test(loc.key)) {
            log.error('invalid sproxyd key', locationInfo);
            locationInvalid = true;
        } else if (resolution.kind === 'notSproxyd') {
            keyNotOnSproxyd = true;
            if (config.verbose) {
                log.info('location not stored on sproxyd, key not checked', {
                    ...locationInfo,
                    configuredDataStoreType: resolution.dataStoreType,
                });
            }
        } else {
            locations.push({ ...loc, resolution });
        }
    }

    let keyError = false;
    let keyMissing = false;
    let keyUnreadable = false;
    let locationUnresolved = false;
    let dupKey = false;

    const onComplete = err => {
        if (err) {
            // only an AbortedError is passed here
            return cb(err);
        }
        status[counters.scanned] += 1;
        const keysPerLocation = status[counters.keysPerLocation];
        for (const { dataStoreName } of allLocations) {
            if (dataStoreName) {
                keysPerLocation[dataStoreName] = (keysPerLocation[dataStoreName] || 0) + 1;
            }
        }
        if (keyNotOnSproxyd) {
            status[counters.keysNotOnSproxyd] += 1;
        }
        if (locationInvalid) {
            status[counters.brokenMetadata] += 1;
        }
        if (locationTypeMismatch) {
            status[counters.locationTypeMismatch] += 1;
        }
        // an object can be counted in several counters
        if (keyMissing) {
            status[counters.missingKeys] += 1;
        }
        if (keyUnreadable) {
            status[counters.unreadableKeys] += 1;
        }
        if (locationUnresolved) {
            status[counters.unresolvedLocations] += 1;
        }
        if (keyError) {
            status[counters.errors] += 1;
        }
        if (dupKey) {
            status[counters.dupKeys] += 1;
        }
        return cb();
    };

    const dupInfo =
        counters.dupKeys &&
        ctx.findDuplicateSproxydKeys.insertVersion(
            objectUrl,
            locations.map(loc => loc.key),
        );
    if (dupInfo) {
        log.error('duplicate sproxyd key found', {
            objectUrl,
            objectUrl2: dupInfo.objectId,
            sproxydKey: dupInfo.key,
        });
        dupKey = true;
    }
    if (!config.checkMissingSproxydKeys) {
        if (config.verbose) {
            for (const loc of locations) {
                log.info('sproxyd key', {
                    objectUrl,
                    sproxydKey: loc.key,
                    dataStoreName: loc.dataStoreName,
                });
            }
        }
        return process.nextTick(onComplete);
    }
    return async.eachSeries(
        locations,
        (loc, locDone) => {
            const { resolution } = loc;
            const keyInfo = { objectUrl, sproxydKey: loc.key, dataStoreName: loc.dataStoreName };
            if (resolution.kind === 'unresolved') {
                log.error('location of sproxyd key not in the location configuration', keyInfo);
                locationUnresolved = true;
                return process.nextTick(locDone);
            }
            keyInfo.sproxydAlias = resolution.alias;
            // existence check
            const sproxydUrl = `http://${config.sproxydHostport}/${resolution.alias}/${loc.key}`;
            return httpRequest(ctx.requestOptions, 'HEAD', sproxydUrl, (err, res) => {
                if (err instanceof AbortedError) {
                    return locDone(err);
                }
                if (err) {
                    log.error('sproxyd check error', {
                        ...keyInfo,
                        error: { message: err.message },
                    });
                    keyError = true;
                } else if (res.statusCode === 404) {
                    log.error('sproxyd check reported missing key', keyInfo);
                    keyMissing = true;
                } else if (res.statusCode === 422) {
                    // the RING cannot process the existing key,
                    // e.g. SCAL_RING_ECORRUPT: too few ARC parts left
                    // to rebuild the data (possible ARC orphan)
                    log.error('sproxyd check reported unreadable key', {
                        ...keyInfo,
                        httpCode: res.statusCode,
                        ringStatus: res.headers['x-scal-ring-status'],
                    });
                    keyUnreadable = true;
                } else if (res.statusCode !== 200) {
                    log.error('sproxyd check returned HTTP error', {
                        ...keyInfo,
                        httpCode: res.statusCode,
                        ringStatus: res.headers['x-scal-ring-status'],
                    });
                    keyError = true;
                } else if (config.verbose) {
                    log.info('sproxyd check returned success', keyInfo);
                }
                return locDone();
            });
        },
        onComplete,
    );
}

/**
 * Tell how the data of an object version or MPU part is to be checked
 * from its "content-length", reporting a missing or invalid one as
 * broken metadata
 *
 * @param {object} ctx - scan context
 * @param {string} objectUrl - URL of the object version or MPU part
 * @param {object} md - parsed metadata, as returned by parseMetadata()
 * @param {object} counters - names of the scan status counters to
 * update, see OBJECT_COUNTERS
 * @return {string} - "skip" if reported, "empty" or "locations", see
 * getDataCheck()
 */
function checkContentLength(ctx, objectUrl, md, counters) {
    const contentLength = md['content-length'];
    if (!Number.isInteger(contentLength) || contentLength < 0) {
        ctx.log.error(
            contentLength === undefined
                ? 'object with missing content-length found'
                : 'object with invalid content-length found',
            { objectUrl, contentLength },
        );
        ctx.status[counters.scanned] += 1;
        ctx.status[counters.brokenMetadata] += 1;
        return 'skip';
    }
    if (contentLength === 0) {
        ctx.status[counters.scanned] += 1;
        return 'empty';
    }
    return 'locations';
}

/**
 * Tell how the data of an object version is to be checked, counting
 * objects whose locations are not to be checked, and reporting a
 * missing or invalid "content-length" as broken metadata
 *
 * @param {object} ctx - scan context
 * @param {string} objectUrl - URL of the object version
 * @param {object} md - parsed metadata, as returned by parseMetadata()
 * @return {string} - one of:
 * - "skip": not to be checked, i.e. a Place Holder Delete (PHD), not
 *   counted, a non-MPU object with --mpu-only, counted as skipped, or
 *   an object with a missing or invalid "content-length", counted as
 *   scanned with broken metadata
 * - "empty": empty object, counted as scanned
 * - "locations": its locations are to be checked
 */
function getDataCheck(ctx, objectUrl, md) {
    if (md.isPHD) {
        return 'skip';
    }
    const isNotMPU = md['content-md5'] && md['content-md5'].indexOf('-') === -1;
    if (ctx.config.mpuOnly && isNotMPU) {
        ctx.status.objectsSkipped += 1;
        return 'skip';
    }
    return checkContentLength(ctx, objectUrl, md, OBJECT_COUNTERS);
}

/**
 * Report a versioned key listed before any master key of its object,
 * as the master key of an object is listed first
 *
 * Called on each listed key, before parsing its metadata, so that
 * keys with broken metadata are accounted for. Reported once per
 * object, from its first listed versioned key.
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {string} key - master or versioned key
 * @return {undefined}
 */
function checkMasterListedFirst(ctx, bucket, key) {
    const objectKey = getObjectKey(key);
    if (objectKey === ctx.bucketState.lastObjectKey) {
        return;
    }
    ctx.bucketState.lastObjectKey = objectKey;
    if (objectKey !== key) {
        ctx.log.error('object versioned key without master key found', {
            objectUrl: getObjectURL(bucket, objectKey),
            versionedKeyUrl: getObjectURL(bucket, key),
        });
        ctx.status.objectsWithVersionWithoutMaster += 1;
    }
}

/**
 * Report the master key waiting for its versioned key when none of
 * its version ID can be listed anymore, unless it is the master key
 * of a null version, which normally has none, or a non-versioned
 * master key, and stop waiting
 *
 * @param {object} ctx - scan context
 * @param {string} objectUrl - URL of the master key
 * @param {object} pendingMaster - ctx.bucketState.pendingMaster
 * @return {undefined}
 */
function reportMasterWithoutVersion(ctx, objectUrl, pendingMaster) {
    if (pendingMaster.versionId !== undefined && !pendingMaster.isNull) {
        ctx.log.error('object master key without versioned key found', {
            objectUrl,
            versionId: pendingMaster.versionId,
        });
        ctx.status.objectsWithMasterWithoutVersion += 1;
    }
    ctx.bucketState.pendingMaster = null;
}

/**
 * Check the versioned keys listed after the master key waiting for
 * them, if any, as versioned keys are listed from the most recent
 * version, i.e. from the smallest version ID:
 *
 * - if the first versioned key listed is of a more recent version
 *   than the master key, the master key is not of the latest version
 *
 * - if no versioned key of its version ID is listed, the master key of
 *   a version that is not a null version is without versioned key,
 *   while the one of a null version is counted if it has one
 *
 * - the master key of a null version followed by a null key is
 *   reported, as an object has at most one null version
 *
 * - a non-versioned master key followed by a versioned key or a null
 *   key is reported
 *
 * Called on each listed key, before parsing its metadata, and at the
 * end of the bucket.
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {string} [nextKey] - next listed master or versioned key,
 * unset at the end of the bucket
 * @return {undefined}
 */
function checkPendingMaster(ctx, bucket, nextKey) {
    const { pendingMaster } = ctx.bucketState;
    if (!pendingMaster) {
        return;
    }
    const objectUrl = getObjectURL(bucket, pendingMaster.key);
    if (nextKey === undefined || getObjectKey(nextKey) !== pendingMaster.key) {
        reportMasterWithoutVersion(ctx, objectUrl, pendingMaster);
        return;
    }
    if (pendingMaster.versionId === undefined) {
        ctx.log.error('object non-versioned master key with versioned keys found', {
            objectUrl,
            versionedKeyUrl: getObjectURL(bucket, nextKey),
        });
        ctx.status.objectsWithNonVersionedMasterAndVersions += 1;
        ctx.bucketState.pendingMaster = null;
        return;
    }
    const versionId = nextKey.slice(pendingMaster.key.length + 1);
    if (versionId === '') {
        // the null key "key\0" of a null version not stored in the
        // master key, listed before the other versioned keys
        if (pendingMaster.isNull) {
            ctx.log.error('object null master key with a null key found', {
                objectUrl,
                versionId: pendingMaster.versionId,
                nullKeyUrl: getObjectURL(bucket, nextKey),
            });
            ctx.status.objectsWithNullMasterAndNullKey += 1;
        }
        return;
    }
    if (!pendingMaster.firstVersionListed) {
        pendingMaster.firstVersionListed = true;
        if (versionId < pendingMaster.versionId) {
            ctx.log.error('object master key not of the latest version found', {
                objectUrl,
                versionId: pendingMaster.versionId,
                latestVersionedKeyUrl: getObjectURL(bucket, nextKey),
            });
            ctx.status.objectsWithMasterNotLatest += 1;
        }
    }
    if (versionId === pendingMaster.versionId) {
        if (pendingMaster.isNull) {
            // the latest null version is normally only stored in the
            // master key, reported at the end of the scan
            ctx.nullVersionsWithVersionedKey += 1;
            if (ctx.config.verbose) {
                ctx.log.warn('null version stored both in master and versioned key found', {
                    objectUrl,
                    versionedKeyUrl: getObjectURL(bucket, nextKey),
                });
            }
        }
        ctx.bucketState.pendingMaster = null;
    } else if (versionId > pendingMaster.versionId) {
        // only older versions are listed next
        reportMasterWithoutVersion(ctx, objectUrl, pendingMaster);
    }
}

/**
 * Tell whether the location of an object version may have been
 * trimmed from its listing entry, as bucketd does for big metadata,
 * e.g. of MPUs with many parts
 *
 * @param {object} md - parsed metadata of the listing entry
 * @return {boolean} - true if its full metadata is to be fetched
 */
function mayHaveTrimmedLocation(md) {
    const contentLength = md['content-length'];
    return !md.location && !md.isPHD && Number.isInteger(contentLength) && contentLength > 0;
}

/**
 * Check an entry of an internal bucket: the checks of its metadata
 * blob apply to all entries, those of locations to MPU parts only
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - internal bucket name
 * @param {string} key - entry key
 * @param {string} value - metadata blob, a valid JSON object
 * @param {object} md - parsed metadata, as returned by parseMetadata()
 * @param {function} cb - callback(err): err is only an AbortedError
 * @return {undefined}
 */
function checkInternalEntry(ctx, bucket, key, value, md, cb) {
    const objectUrl = getObjectURL(bucket, key);
    const counters = getEntryCounters(bucket, key);
    if (!checkMetadataBlob(ctx, objectUrl, value, counters)) {
        return process.nextTick(cb);
    }
    if (!isMpuPart(bucket, key)) {
        ctx.status[counters.scanned] += 1;
        return process.nextTick(cb);
    }
    if (checkContentLength(ctx, objectUrl, md, counters) !== 'locations') {
        return process.nextTick(cb);
    }
    // before md-model-version 3, "partLocations" is a single location
    // object. It is never trimmed from listings, unlike "location".
    const { partLocations } = md;
    const isSingleLocation = partLocations && typeof partLocations === 'object' && !Array.isArray(partLocations);
    return checkSproxydKeys(ctx, objectUrl, isSingleLocation ? [partLocations] : partLocations, counters, cb);
}

/**
 * Fetch the metadata of an object from bucketd and check it
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {string} itemKey - object key, may be a versioned key
 * @param {function} cb - callback(err, locations): err is only an
 * AbortedError; locations is the locations array of the object, unset
 * if its metadata could not be fetched or is invalid, or if its
 * locations are not to be checked, see getDataCheck()
 * @return {undefined}
 */
function fetchAndCheckObject(ctx, bucket, itemKey, cb) {
    const objectUrl = getObjectURL(bucket, itemKey);
    const isInternal = isInternalBucket(bucket);
    const counters = getEntryCounters(bucket, itemKey);
    return fetchObjectMetadata(ctx, bucket, itemKey, (err, value) => {
        if (err instanceof AbortedError) {
            return cb(err);
        }
        if (err) {
            ctx.log.error('error fetching object locations array', {
                objectUrl,
                error: { message: err.message },
            });
            ctx.status[counters.scanned] += 1;
            ctx.status[counters.errors] += 1;
            return cb();
        }
        const md = parseEntryMetadata(ctx, objectUrl, value, counters);
        if (!md) {
            return cb();
        }
        if (isInternal) {
            return checkInternalEntry(ctx, bucket, itemKey, value, md, cb);
        }
        if (!checkMetadata(ctx, bucket, itemKey, value, md) || getDataCheck(ctx, objectUrl, md) !== 'locations') {
            return cb();
        }
        const locations = md.location;
        return checkSproxydKeys(ctx, objectUrl, locations, OBJECT_COUNTERS, checkErr => {
            if (checkErr) {
                return cb(checkErr);
            }
            return cb(null, locations);
        });
    });
}

function listBucketIter(ctx, bucket, cb) {
    const { config, status, digestsStream } = ctx;
    const isInternal = isInternalBucket(bucket);
    const url = getBucketdURL(config.bucketdHostport, {
        Bucket: bucket,
        MaxKeys: config.listingLimit,
        KeyMarker: status.KeyMarker,
    });
    getJSON(ctx.requestOptions, url, (err, resp) => {
        if (err) {
            return cb(err.statusCode === 404 ? new BucketDeletedError(`bucket ${bucket} was deleted`) : err);
        }
        const { Contents, IsTruncated } = resp;
        // A master key ending a truncated listing is left to the next
        // listing, so that it is listed along with its first versioned
        // keys, as consecutive listings may see different states of
        // the bucket. Not when it is the only entry, for the scan to
        // move forward.
        const deferLastEntry = IsTruncated && Contents.length > 1 && !Contents[Contents.length - 1].key.includes('\0');
        const entries = deferLastEntry ? Contents.slice(0, -1) : Contents;

        return async.mapLimit(
            entries,
            config.workers,
            (item, itemDone) => {
                if (item.key.startsWith(versioning.VersioningConstants.DbPrefixes.Replay)) {
                    return itemDone();
                }
                checkPendingMaster(ctx, bucket, item.key);
                checkMasterListedFirst(ctx, bucket, item.key);
                const vidSepPos = item.key.lastIndexOf('\0');
                const objectUrl = getObjectURL(bucket, item.key);
                let digestKey = item.key;

                const md = parseEntryMetadata(ctx, objectUrl, item.value, getEntryCounters(bucket, item.key));
                if (!md) {
                    ctx.findDuplicateSproxydKeys.skipVersion();
                    return itemDone();
                }
                if (isInternal) {
                    // not part of the listing digests, as followerDiff
                    // ignores internal buckets
                    return checkInternalEntry(ctx, bucket, item.key, item.value, md, checkErr => itemDone(checkErr));
                }
                // listing entries whose location may have been trimmed
                // are checked from their fetched metadata, so that
                // issues are reported once. Their version ID is still
                // used to skip versioned keys, as fetching is
                // asynchronous.
                const fetchFullMetadata = mayHaveTrimmedLocation(md);
                if (!fetchFullMetadata && !checkMetadata(ctx, bucket, item.key, item.value, md)) {
                    ctx.findDuplicateSproxydKeys.skipVersion();
                    return itemDone();
                }
                if (vidSepPos === -1) {
                    if (fetchFullMetadata) {
                        // duplicate "versionId" fields are reported from
                        // the fetched metadata
                        keepFirstVersionId(item.value, md);
                    }
                    ctx.bucketState.lastMasterKey = item.key;
                    ctx.bucketState.lastMasterVersionId = md.versionId;
                    // master keys other than PHDs are checked against
                    // the keys listed next (in v0 buckets), see
                    // checkPendingMaster()
                    if (
                        ctx.bucketState.vFormat === versioning.VersioningConstants.BucketVersioningKeyFormat.v0 &&
                        !md.isPHD
                    ) {
                        ctx.bucketState.pendingMaster = {
                            key: item.key,
                            versionId: md.versionId,
                            isNull: Boolean(md.isNull),
                        };
                    }
                    if (md.versionId) {
                        digestKey = `${item.key}\0${md.versionId}`;
                    }
                } else {
                    const masterKey = item.key.slice(0, vidSepPos);
                    const { lastMasterKey, lastMasterVersionId } = ctx.bucketState;
                    if (masterKey === lastMasterKey && md.versionId === lastMasterVersionId) {
                        // we have already processed this versioned key as
                        // the master key, so skip it
                        ctx.findDuplicateSproxydKeys.skipVersion();
                        return itemDone();
                    }
                }

                if (fetchFullMetadata) {
                    return fetchAndCheckObject(ctx, bucket, item.key, (checkErr, location) => {
                        if (checkErr) {
                            return itemDone(checkErr);
                        }
                        if (location && digestsStream) {
                            // thanks to preservation of JS object attribute
                            // order, we can attach the locations array and
                            // reconstruct the metadata blob to match what is
                            // stored in the DB on disk. This is needed for
                            // the block digests to have a chance to match.
                            const fullMdBlob = JSON.stringify(Object.assign(md, { location }));
                            return itemDone(null, { key: digestKey, value: fullMdBlob });
                        }
                        // if there was an error fetching locations, just ignore the entry
                        return itemDone();
                    });
                }

                switch (getDataCheck(ctx, objectUrl, md)) {
                case 'skip':
                    ctx.findDuplicateSproxydKeys.skipVersion();
                    return itemDone();
                case 'empty':
                    ctx.findDuplicateSproxydKeys.skipVersion();
                    // empty objects should be included in the digest,
                    // hence returning their metadata to the map results
                    return itemDone(null, { key: digestKey, value: item.value });
                default:
                    // "locations": checked below
                    break;
                }

                return checkSproxydKeys(ctx, objectUrl, md.location, OBJECT_COUNTERS, checkErr => {
                    if (checkErr) {
                        return itemDone(checkErr);
                    }
                    return itemDone(null, { key: digestKey, value: item.value });
                });
            },
            (itemsErr, items) => {
                if (itemsErr) {
                    // only an AbortedError is passed here
                    return cb(itemsErr);
                }
                if (ctx.digestsError) {
                    return cb(ctx.digestsError);
                }
                if (IsTruncated) {
                    status.KeyMarker = entries[entries.length - 1].key;
                }
                if (digestsStream) {
                    items.forEach(item => {
                        if (item) {
                            const { key, value } = item;
                            digestsStream.write({ key: `${bucket}/${key}`, value });
                        }
                    });
                }
                if (digestsStream && digestsStream.writableNeedDrain) {
                    // 'close' instead of 'drain' if the digests output failed
                    return waitForEvent(ctx, digestsStream, ['drain', 'close'],
                        drainErr => cb(drainErr || ctx.digestsError, IsTruncated));
                }
                return cb(null, IsTruncated);
            },
        );
    });
}

/**
 * Fetch the versioning key format of a bucket into ctx.bucketState,
 * retrying on errors, and warning about buckets not in the v0 format,
 * whose noncurrent versions are not listed
 *
 * @param {object} ctx - scan context
 * @param {string} bucket - bucket name
 * @param {function} cb - callback(err): err is an AbortedError, a 404
 * error (not retried), or the last error if all attempts failed. If
 * the bucket does not exist, ctx.bucketState.vFormat is left unset, as
 * the listing reports it.
 * @return {undefined}
 */
function fetchBucketVFormat(ctx, bucket, cb) {
    const { BucketVersioningKeyFormat } = versioning.VersioningConstants;
    return async.retry(
        {
            ...RETRY_OPTIONS,
            // a 404 does not change on retry: either the bucket does
            // not exist, or the leader does not serve the route
            errorFilter: err => !(err instanceof AbortedError) && err.statusCode !== 404,
        },
        done => getBucketVFormat(ctx.requestOptions, ctx.config.bucketdHostport, bucket, done),
        (err, vFormat) => {
            if (err && err.bucketNotFound) {
                return cb();
            }
            if (err) {
                return cb(err);
            }
            ctx.bucketState.vFormat = vFormat;
            if (vFormat !== BucketVersioningKeyFormat.v0) {
                ctx.log.warn('bucket not in v0 versioning key format: noncurrent versions are not scanned', {
                    bucket,
                    vFormat,
                });
            }
            return cb();
        },
    );
}

/**
 * Get the object key of a master or versioned key
 *
 * @param {string} key - master or versioned key
 * @return {string} - object key
 */
function getObjectKey(key) {
    const vidSepPos = key.lastIndexOf('\0');
    return vidSepPos === -1 ? key : key.slice(0, vidSepPos);
}

function listBucket(ctx, bucket, cb) {
    ctx.status.bucketInProgress = bucket;

    ctx.bucketState = createBucketState(ctx.status.KeyMarker);
    ctx.findDuplicateSproxydKeys = new FindDuplicateSproxydKeys(DUPLICATE_KEYS_WINDOW_SIZE);

    logProgress(ctx, 'start scanning bucket');
    if (isInternalBucket(bucket)) {
        // the versioning key format does not matter for internal
        // buckets, as their entries have no versions
        listBucketKeys(ctx, bucket, cb);
        return;
    }
    async.series([done => fetchBucketVFormat(ctx, bucket, done), done => listBucketKeys(ctx, bucket, done)], err =>
        cb(err),
    );
}

function listBucketKeys(ctx, bucket, cb) {
    async.doWhilst(
        done =>
            async.retry(
                {
                    ...RETRY_OPTIONS,
                    errorFilter: err =>
                        !(err instanceof AbortedError) &&
                        !(err instanceof BucketDeletedError) &&
                        err !== ctx.digestsError,
                },
                _done => listBucketIter(ctx, bucket, _done),
                done,
            ),
        async IsTruncated => IsTruncated,
        err => {
            if (err instanceof AbortedError) {
                // keep the scan position in the status, as the
                // last status logged when stopping the scan
                return cb(err);
            }
            if (err instanceof BucketDeletedError) {
                // the bucket was deleted during scan, so we continue
                // to next bucket
                ctx.status.bucketsDeleted += 1;
            } else if (!err) {
                // a master key ending the bucket has no versioned key
                checkPendingMaster(ctx, bucket);
            }
            ctx.status.bucketInProgress = null;
            ctx.status.KeyMarker = '';
            if (ctx.digestsStream) {
                // flush the digests stream to output the last bucket block
                ctx.digestsStream.flush();
            }
            return cb(err instanceof BucketDeletedError ? null : err);
        },
    );
}

function consumeStdin(ctx, cb) {
    const { config, log } = ctx;
    ctx.findDuplicateSproxydKeys = new FindDuplicateSproxydKeys(DUPLICATE_KEYS_WINDOW_SIZE);

    const itemStream = ctx.stdin.pipe(jsonStream.parse());
    const done = abortableCallback(
        ctx,
        () => {
            ctx.stdin.unpipe(itemStream);
            itemStream.destroy();
        },
        cb,
    );
    let nParallel = 0;
    let streamDone = false;

    itemStream
        .on('data', item => {
            if (!item.bucket) {
                log.error('missing "bucket" attribute in JSON stream item');
                return undefined;
            }
            if (!item.key) {
                log.error('missing "key" attribute in JSON stream item');
                return undefined;
            }
            ++nParallel;
            if (nParallel === config.workers) {
                itemStream.pause();
            }
            return fetchAndCheckObject(ctx, item.bucket, item.key, err => {
                if (err) {
                    // only an AbortedError is passed here, the abort
                    // signal listener has already stopped the stream
                    return done(err);
                }
                if (nParallel === config.workers) {
                    itemStream.resume();
                }
                --nParallel;
                if (nParallel === 0 && streamDone) {
                    done();
                }
                return undefined;
            });
        })
        .on('end', () => {
            streamDone = true;
            if (nParallel === 0) {
                done();
            }
        })
        .on('error', err => {
            log.error('error parsing JSON input', {
                error: err.message,
            });
            done(err);
        });
    return undefined;
}

/**
 * Get the process exit code reflecting the scan results
 *
 * @param {object} scanStatus - scan status counters
 * @return {number} - 0 if no issue was found, otherwise the exit
 * code of the first kind of issue found, see SCAN_ISSUES
 */
function getExitCode(scanStatus) {
    const match = SCAN_ISSUES.find(({ counters }) => Object.values(counters).some(counter => scanStatus[counter]));
    return match ? match.exitCode : 0;
}

/**
 * Run the scan
 *
 * @param {object} ctx - scan context, see createScanContext()
 * @param {function} cb - callback(err, exitCode): err is a
 * UsageError for invalid options, an AbortedError if the scan was
 * aborted through ctx.signal, or another error if the scan could not
 * complete; exitCode is the process exit code reflecting the scan
 * results, see getExitCode()
 * @return {undefined}
 */
function runScan(ctx, cb) {
    const { config } = ctx;
    ctx.progressTimer = setInterval(() => logProgress(ctx, 'progress update'), config.logProgressInterval * 1000);
    async.series(
        [
            done => initSproxydLocationResolver(ctx, done),
            done => raftSessionsToBuckets(ctx, done),
            done => {
                if (config.fromUrl) {
                    try {
                        setupFromUrl(ctx, config.fromUrl);
                    } catch (err) {
                        return done(err);
                    }
                }
                if (config.keysFromStdin) {
                    return consumeStdin(ctx, done);
                }
                return async.eachSeries(
                    ctx.remainingBuckets,
                    (bucket, bucketDone) => listBucket(ctx, bucket, bucketDone),
                    done,
                );
            },
            done => {
                if (!ctx.digestsStream) {
                    return done();
                }
                if (ctx.digestsError) {
                    return done(ctx.digestsError);
                }
                ctx.digestsStream.end();
                return waitForEvent(ctx, ctx.levelStream, 'close', err => done(err || ctx.digestsError));
            },
        ],
        err => destroyDigestsStreams(ctx, () => {
            releaseResources(ctx);

            // the last status of an aborted scan is logged by stop()
            if (err instanceof UsageError || err instanceof AbortedError) {
                return cb(err);
            }
            if (err) {
                ctx.log.error('an error occurred during scan', {
                    error: { message: err.message },
                });
                logProgress(ctx, 'last status');
                return cb(err);
            }
            if (ctx.nullVersionsWithVersionedKey > 0) {
                ctx.log.warn('null versions stored both in master and versioned keys found', {
                    count: ctx.nullVersionsWithVersionedKey,
                    ...(config.verbose ? {} : { hint: 'run with --verbose to log each of them' }),
                });
            }
            logProgress(ctx, 'completed scan');
            return cb(null, getExitCode(ctx.status));
        }),
    );
}

/**
 * Destroy the listing digests streams if still open, which happens
 * after a failed or aborted scan, closing the digests database
 *
 * @param {object} ctx - scan context
 * @param {function} cb - callback() called once the digests database
 * is closed
 * @return {undefined}
 */
function destroyDigestsStreams(ctx, cb) {
    if (!ctx.levelStream || ctx.levelStream.closed) {
        return process.nextTick(cb);
    }
    ctx.levelStream.once('close', () => cb());
    ctx.digestsStream.destroy();
    ctx.levelStream.destroy();
    return undefined;
}

/**
 * Release the resources that would keep the process alive
 *
 * @param {object} ctx - scan context
 * @return {undefined}
 */
function releaseResources(ctx) {
    clearInterval(ctx.progressTimer);
    ctx.httpAgent.destroy();
}

/**
 * Stop a running scan, logging its last status
 *
 * Called when ctx.signal is aborted: in-flight requests are aborted
 * by the signal, and the scan functions stop with an AbortedError.
 * The scan is not meant to be resumed afterwards.
 *
 * @param {object} ctx - scan context
 * @return {undefined}
 */
function stop(ctx) {
    const { reason } = ctx.signal;
    ctx.log.info('stopping execution', {
        reason: reason instanceof AbortedError ? reason.message : undefined,
    });
    logProgress(ctx, 'last status');
    releaseResources(ctx);
}

/**
 * Scan the metadata of objects, see USAGE for details
 *
 * @param {object} params - parameters
 * @param {string[]} [params.argv] - command-line arguments,
 * including the node executable and script path (e.g. process.argv)
 * @param {object} [params.env] - environment variables
 * (e.g. process.env)
 * @param {AbortSignal} [params.signal] - signal to stop the scan:
 * when aborted, the scan logs its last status and the returned
 * promise is rejected with the abort reason once the scan has
 * stopped
 * @param {stream.Readable} [params.stdin] - input stream of objects
 * to scan with the "keysFromStdin" option, defaults to process.stdin
 * @param {werelogs.Logger} [params.logger] - logger, defaults to a
 * "s3utils:metadataScan" logger
 * @return {Promise<object>} - resolves with { status, exitCode }
 * when the scan completes, where "status" holds the scan counters
 * and "exitCode" is the process exit code reflecting the scan
 * results (see getExitCode()); rejects with a UsageError on invalid
 * options, or with another error if the scan could not complete
 */
function metadataScan({
    argv = [],
    env = {},
    signal,
    stdin = process.stdin,
    logger = new Logger('s3utils:metadataScan'),
} = {}) {
    return new Promise((resolve, reject) => {
        if (signal && signal.aborted) {
            return reject(signal.reason);
        }
        let config;
        try {
            config = getConfig({ env, argv });
        } catch (err) {
            return reject(new UsageError(err.message));
        }
        let ctx;
        try {
            ctx = createScanContext(config, logger, stdin, signal);
        } catch (err) {
            logger.error('error initializing scan', {
                error: { message: err.message },
            });
            return reject(err);
        }
        // registered before any other abort listener from the scan
        // functions, so that the last status is logged first
        const onAbort = () => stop(ctx);
        if (signal) {
            signal.addEventListener('abort', onAbort, { once: true });
        }
        return runScan(ctx, (err, exitCode) => {
            if (signal) {
                signal.removeEventListener('abort', onAbort);
            }
            if (err instanceof AbortedError) {
                return reject(signal.reason);
            }
            if (err) {
                return reject(err);
            }
            return resolve({ status: ctx.status, exitCode });
        });
    });
}

// Run the scan and wire up signal handlers only when this file is launched
// as a CLI. Skip both when a test requires the file as a module — otherwise
// the SIGINT / SIGTERM handlers would register against the Jest worker
// process and silently exit it on signal (which would mask CI timeouts as
// passing runs).
if (require.main === module) {
    if (isHelpRequested(process.argv.slice(2))) {
        console.log(USAGE);
        process.exit(0);
    }
    const abortController = new AbortController();
    for (const signal of ['SIGINT', 'SIGHUP', 'SIGQUIT', 'SIGTERM']) {
        process.on(signal, () => {
            // abort listeners run synchronously, so the last status
            // is logged before exiting
            abortController.abort(new AbortedError(`interrupted by signal ${signal}`));
            // shell convention, to tell an interrupted scan from a
            // completed one (0 or 101-116) and from a failed one (1)
            process.exit(128 + os.constants.signals[signal]);
        });
    }
    metadataScan({
        argv: process.argv,
        env: process.env,
        signal: abortController.signal,
    }).then(
        ({ exitCode }) => process.exit(exitCode),
        err => {
            if (err instanceof UsageError) {
                console.error(`ERROR: ${err.message}`);
                console.error(USAGE);
            }
            process.exit(1);
        },
    );
}

module.exports = {
    metadataScan,
    UsageError,
    AbortedError,
    createScanStatus,
    logProgress,
    getExitCode,
};
