/**
 * Get the URL of a bucket, object or object version
 *
 * @param {string} [bucket] - bucket name
 * @param {string} [objectKey] - object key
 * @param {string} [versionId] - version ID, "null" for a null key
 * @return {string} - "s3://[bucket[/objectKey[?versionId=versionId]]]",
 * with URL-encoded object key and version ID
 */
function getObjectURL(bucket, objectKey, versionId) {
    if (!bucket) {
        return 's3://';
    }
    if (!objectKey) {
        return `s3://${bucket}`;
    }
    const objectUrl = `s3://${bucket}/${encodeURIComponent(objectKey)}`;
    return versionId === undefined ? objectUrl : `${objectUrl}?versionId=${encodeURIComponent(versionId)}`;
}

module.exports = getObjectURL;
