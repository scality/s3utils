const getObjectURL = require('./getObjectURL');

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

module.exports = {
    getMasterInfo,
    updateHasMasterVersion,
    findObjectIssues,
};
