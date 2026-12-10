const getObjectURL = require('./getObjectURL');

/*
 * The state of an object holds what is needed to check the consistency
 * between its keys. It is the "object" shared by the chunks of the object
 * listed by ObjectLister, on which are set:
 *
 * - masterInfo {object} [optional]: see getMasterInfo(), unset if there
 *   is no master key or if its metadata is invalid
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
 * Find the inconsistencies between the keys of an object
 *
 * @param {string} bucket - bucket name
 * @param {object} state - object state, see above
 * @return {object[]} - issues, as { counter, message, data }: scan
 * status counter to update, and message and data to log
 */
function findObjectIssues(bucket, state) {
    const { objectKey, master, nullKey, latestVersionId } = state;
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
    return issues;
}

module.exports = {
    getMasterInfo,
    findObjectIssues,
};
