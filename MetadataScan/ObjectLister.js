/**
 * Lists the keys of a bucket grouped by object, in listing order
 *
 * The keys of an object are returned in one or more chunks, as an
 * object may have too many versions to hold them all in memory:
 *
 * - object {object}: description of the object, see below
 * - versions {object[]}: entries of versioned keys other than the null
 *   key, from the most recent version. The first chunk has at least one
 *   if the object has any.
 * - isFirst {boolean}: true for the first chunk of the object
 * - isLast {boolean}: true for the last chunk of the object, which may
 *   have no entry
 *
 * All chunks of an object share the same "object", on which the caller
 * can keep its own state of the object. It is complete from the first
 * chunk, with:
 *
 * - objectKey {string}: object key
 * - master {object} [optional]: entry of the master key
 * - nullKey {object} [optional]: entry of the null key
 * - latestVersionId {string} [optional]: version ID of the most recent
 *   version, other than the null key
 *
 * Entries are those of BucketReader.listEntries().
 */
class ObjectLister {
    /**
     * @param {BucketReader} bucketReader - lists the entries
     * @param {string} bucket - bucket name
     * @param {object} options - options
     * @param {string} options.vFormat - versioning key format of the
     * bucket
     * @param {object} [options.range] - range of keys to list, with
     * "gt", "gte", "lt" or "lte" attributes, defaults to the whole bucket
     * @param {number} [options.maxKeys] - number of keys to list at a
     * time, defaults to the listing limit of the bucket reader
     */
    constructor(bucketReader, bucket, { vFormat, range = {}, maxKeys }) {
        this._bucketReader = bucketReader;
        this._bucket = bucket;
        this._vFormat = vFormat;
        this._range = range;
        this._maxKeys = maxKeys;
        // chunk of the object whose next keys are yet to be listed, not
        // returned yet
        this._pendingChunk = null;
    }

    /**
     * List the next chunks. It can be called again after an error to
     * retry the listing.
     *
     * @param {function} cb - callback(err, { chunks, isTruncated }):
     * chunks may be empty even if isTruncated is true
     * @return {undefined}
     */
    next(cb) {
        const params = { vFormat: this._vFormat, maxKeys: this._maxKeys, ...this._range };
        this._bucketReader.listEntries(this._bucket, params, (err, page) => {
            if (err) {
                return cb(err);
            }
            return cb(null, { chunks: this._processPage(page), isTruncated: page.isTruncated });
        });
    }

    /**
     * Set the range of the next page, keeping its end
     *
     * @param {object} rangeStart - start of the range, as { gt } or { gte }
     * @return {undefined}
     */
    _setNextRange(rangeStart) {
        const { gt, gte, ...rangeEnd } = this._range;
        this._range = { ...rangeStart, ...rangeEnd };
    }

    /**
     * Group the entries of a page, and set the range of the next one
     *
     * @param {object} page - page, see BucketReader.listEntries()
     * @return {object[]} - chunks
     */
    _processPage({ entries, isTruncated, lastKey }) {
        const chunks = this._pendingChunk ? [this._pendingChunk] : [];
        this._pendingChunk = null;
        // index of the first entry of the last chunk
        let lastChunkIndex = 0;
        for (const [index, entry] of entries.entries()) {
            const { objectKey, versionId } = entry;
            if (chunks.length === 0 || chunks[chunks.length - 1].object.objectKey !== objectKey) {
                chunks.push({ object: { objectKey }, versions: [], isFirst: true, isLast: true });
                lastChunkIndex = index;
            }
            const { object, versions } = chunks[chunks.length - 1];
            if (versionId === undefined) {
                object.master = entry;
            } else if (versionId === 'null') {
                object.nullKey = entry;
            } else {
                versions.push(entry);
                object.latestVersionId = object.latestVersionId || versionId;
            }
        }
        if (!isTruncated) {
            return chunks;
        }

        this._setNextRange({ gt: lastKey });
        const lastChunk = chunks.pop();
        if (!lastChunk) {
            return chunks;
        }
        if (lastChunk.versions.length > 0) {
            this._pendingChunk = { object: lastChunk.object, versions: [], isFirst: false, isLast: true };
            chunks.push({ ...lastChunk, isLast: false });
        } else if (lastChunkIndex > 0) {
            // Leave the object to the next page, so that its first keys
            // are listed together, as consecutive listings may see
            // different states of the bucket. Not when it starts the
            // page, for the listing to move forward.
            this._setNextRange({ gte: lastChunk.object.objectKey });
        } else {
            this._pendingChunk = lastChunk;
        }
        return chunks;
    }
}

module.exports = ObjectLister;
