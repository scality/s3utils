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

module.exports = {
    parseKey,
};
