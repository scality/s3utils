const { parseMetadata, keepFirstVersionId, isInfiniteVersionIdStub } = require('./parseMetadata');
const ObjectLister = require('./ObjectLister');
const { formatKey } = require('./versionedKeys');
const getObjectURL = require('./getObjectURL');

// number of times the keys of an object are read again if its master
// key changes in the meantime
const MAX_READ_ATTEMPTS = 5;

/*
 * The state of an object holds what is needed to check the consistency
 * between its keys. It is the "object" shared by the chunks of the object
 * listed by ObjectLister, on which are set:
 *
 * - masterInfo {object} [optional]: see getMasterInfo(), unset if there
 *   is no master key or if its metadata is invalid
 * - hasMasterVersion {boolean} [optional]: true if the version of the
 *   master key has a versioned key, see updateHasMasterVersion()
 */

/**
 * Get the attributes of a master key needed to check the keys of its
 * object
 *
 * @param {object} md - parsed metadata of the master key
 * @return {object} - { versionId, isNull, isPHD }
 */
function getMasterInfo(md) {
    return {
        versionId: md.versionId,
        isNull: Boolean(md.isNull),
        isPHD: Boolean(md.isPHD),
    };
}

/**
 * Update whether the version of a master key has a versioned key
 *
 * @param {object} state - object state, updated
 * @param {object[]} versions - entries of versioned keys of the object
 * @return {undefined}
 */
function updateHasMasterVersion(state, versions) {
    const { masterInfo, hasMasterVersion } = state;
    if (masterInfo && !hasMasterVersion) {
        // eslint-disable-next-line no-param-reassign
        state.hasMasterVersion = versions.some(({ versionId }) => versionId === masterInfo.versionId);
    }
}

/**
 * Tell whether an object has a master key that should have a versioned
 * key, but none is known
 *
 * @param {object} state - object state
 * @return {boolean} - true if the versioned key is missing
 */
function isMasterVersionMissing({ masterInfo, hasMasterVersion }) {
    return (
        Boolean(masterInfo) &&
        !masterInfo.isPHD &&
        masterInfo.versionId !== undefined &&
        !masterInfo.isNull &&
        !hasMasterVersion
    );
}

/**
 * Find the inconsistencies between the keys of an object
 *
 * PHDs and master keys with invalid metadata are not checked.
 *
 * @param {string} bucket - bucket name
 * @param {object} state - object state, see above
 * @return {object[]} - issues, as { counter, message, data }: scan
 * status counter to update, and message and data to log
 */
function findObjectIssues(bucket, state) {
    const { objectKey, master, masterInfo, nullKey, latestVersionId } = state;
    const objectUrl = getObjectURL(bucket, objectKey);
    const firstVersionId = nullKey ? nullKey.versionId : latestVersionId;
    const issues = [];
    if (!master && firstVersionId) {
        issues.push({
            counter: 'objectsWithVersionWithoutMaster',
            message: 'object versioned key without master key found',
            data: { objectUrl, versionedKeyUrl: getObjectURL(bucket, objectKey, firstVersionId) },
        });
    }
    if (!masterInfo || masterInfo.isPHD) {
        return issues;
    }
    const { versionId, isNull } = masterInfo;
    if (versionId === undefined) {
        if (firstVersionId) {
            issues.push({
                counter: 'objectsWithNonVersionedMasterAndVersions',
                message: 'object non-versioned master key with versioned keys found',
                data: { objectUrl, versionedKeyUrl: getObjectURL(bucket, objectKey, firstVersionId) },
            });
        }
        return issues;
    }
    if (isNull && nullKey) {
        // an object has at most one null version
        issues.push({
            counter: 'objectsWithNullMasterAndNullKey',
            message: 'object null master key with a null key found',
            data: { objectUrl, versionId, nullKeyUrl: getObjectURL(bucket, objectKey, nullKey.versionId) },
        });
    }
    // more recent versions have smaller version IDs
    if (latestVersionId && latestVersionId < versionId) {
        issues.push({
            counter: 'objectsWithMasterNotLatest',
            message: 'object master key not of the latest version found',
            data: { objectUrl, versionId, latestVersionedKeyUrl: getObjectURL(bucket, objectKey, latestVersionId) },
        });
    }
    if (isMasterVersionMissing(state)) {
        issues.push({
            counter: 'objectsWithMasterWithoutVersion',
            message: 'object master key without versioned key found',
            data: { objectUrl, versionId },
        });
    }
    return issues;
}

/**
 * Parse the metadata of a master key, without reporting its issues
 *
 * @param {string} value - metadata blob
 * @return {object|undefined} - see getMasterInfo(), undefined if the
 * metadata is invalid
 */
function parseMaster(value) {
    const { md, error } = parseMetadata(value);
    if (error || value === '{}' || isInfiniteVersionIdStub(md)) {
        return undefined;
    }
    keepFirstVersionId(value, md);
    return getMasterInfo(md);
}

/**
 * List the first keys of an object: its master key, null key and latest
 * version
 *
 * @param {BucketReader} bucketReader - lists the keys
 * @param {string} bucket - bucket name
 * @param {string} vFormat - versioning key format of the bucket
 * @param {string} objectKey - object key
 * @param {function} cb - callback(err, state)
 * @return {undefined}
 */
function listFirstKeys(bucketReader, bucket, vFormat, objectKey, cb) {
    const lister = new ObjectLister(bucketReader, bucket, {
        vFormat,
        // "\x01" follows the "\0" separator of versioned keys
        range: { gte: objectKey, lt: `${objectKey}\x01` },
        maxKeys: 3,
    });
    lister.next((err, page) => {
        if (err) {
            return cb(err);
        }
        if (page.chunks.length === 0) {
            return cb(null, { objectKey });
        }
        const { object, versions } = page.chunks[0];
        if (object.master) {
            object.masterInfo = parseMaster(object.master.value);
            updateHasMasterVersion(object, versions);
        }
        return cb(null, object);
    });
}

/**
 * Read the current state of an object, to check again an object whose
 * keys were not listed all at once: they may have been listed in
 * different states if the object was updated in the meantime
 *
 * The keys are listed rather than requested one by one: a listing reads
 * a single state of the object, and finds versions not known yet. Only
 * the version of the master key may need a second listing: if it is not
 * found, the state is valid only if the master key is still the same.
 *
 * @param {BucketReader} bucketReader - lists the keys
 * @param {string} bucket - bucket name
 * @param {string} vFormat - versioning key format of the bucket
 * @param {string} objectKey - object key
 * @param {function} cb - callback(err, state): state is the object
 * state, see above, or null if the master key changed on each attempt
 * @return {undefined}
 */
function readObjectState(bucketReader, bucket, vFormat, objectKey, cb) {
    const checkMasterVersion = (state, attempt) => {
        if (!isMasterVersionMissing(state)) {
            return cb(null, state);
        }
        const { versionId } = state.masterInfo;
        const masterVersionKey = formatKey(objectKey, versionId);
        const lister = new ObjectLister(bucketReader, bucket, {
            vFormat,
            range: { gte: masterVersionKey, lte: masterVersionKey },
        });
        return lister.next((err, page) => {
            if (err) {
                return cb(err);
            }
            if (page.chunks.length > 0) {
                return cb(null, { ...state, hasMasterVersion: true });
            }
            return listFirstKeys(bucketReader, bucket, vFormat, objectKey, (listErr, newState) => {
                if (listErr) {
                    return cb(listErr);
                }
                if (isMasterVersionMissing(newState) && newState.masterInfo.versionId === versionId) {
                    return cb(null, newState);
                }
                if (attempt === MAX_READ_ATTEMPTS) {
                    return cb(null, null);
                }
                return checkMasterVersion(newState, attempt + 1);
            });
        });
    };
    listFirstKeys(bucketReader, bucket, vFormat, objectKey, (err, state) =>
        err ? cb(err) : checkMasterVersion(state, 1),
    );
}

module.exports = {
    getMasterInfo,
    updateHasMasterVersion,
    findObjectIssues,
    readObjectState,
};
