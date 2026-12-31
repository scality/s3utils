/**
 * Split a master or versioned key into its object key and version ID
 *
 * @param {string} key - "<objectKey>" for a master key,
 * "<objectKey>\0<versionId>" for a versioned key, or "<objectKey>\0"
 * for a null key
 * @return {object} - { objectKey, versionId }: versionId is undefined
 * for a master key and "null" for a null key
 */
function parseKey(key) {
    const vidSepPos = key.lastIndexOf('\0');
    if (vidSepPos === -1) {
        return { objectKey: key, versionId: undefined };
    }
    return { objectKey: key.slice(0, vidSepPos), versionId: key.slice(vidSepPos + 1) || 'null' };
}

/**
 * Join an object key and version ID, see parseKey()
 *
 * @param {string} objectKey - object key
 * @param {string} [versionId] - version ID, "null" for a null key
 * @return {string} - master or versioned key
 */
function formatKey(objectKey, versionId) {
    if (versionId === undefined) {
        return objectKey;
    }
    return `${objectKey}\0${versionId === 'null' ? '' : versionId}`;
}

module.exports = {
    parseKey,
    formatKey,
};
