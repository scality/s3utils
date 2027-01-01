const ObjectLister = require('../../../MetadataScan/ObjectLister');
const { parseKey } = require('../../../MetadataScan/versionedKeys');

/**
 * Create a fake BucketReader listing the given keys
 */
function createReader(keys, limit) {
    const listEntries = jest.fn((bucket, range, cb) => {
        const listed = keys
            .filter(key => (range.gt === undefined || key > range.gt) && (range.gte === undefined || key >= range.gte))
            .slice(0, limit);
        process.nextTick(cb, null, {
            entries: listed.map(key => ({ ...parseKey(key), value: `value of ${key}` })),
            isTruncated: listed.length >= limit,
            lastKey: listed[listed.length - 1],
        });
    });
    return { listEntries };
}

function createLister(reader, { range } = {}) {
    return new ObjectLister(reader, 'bucket', { vFormat: 'v0', range });
}

function next(lister) {
    return new Promise((resolve, reject) => {
        lister.next((err, page) => (err ? reject(err) : resolve(page)));
    });
}

async function listChunks(lister) {
    const chunks = [];
    let page;
    do {
        page = await next(lister);
        chunks.push(...page.chunks);
    } while (page.isTruncated);
    return chunks;
}

/**
 * Convert a chunk to a more readable form
 */
function chunkKeys({ object, versions, isFirst, isLast }) {
    const { objectKey, master, nullKey } = object;
    return {
        objectKey,
        master: master && master.value,
        nullKey: nullKey && nullKey.value,
        versions: versions.map(({ versionId }) => versionId),
        isFirst,
        isLast,
    };
}

/**
 * Get the object keys of chunks, once per object
 */
function getObjectKeys(chunks) {
    return Array.from(new Set(chunks.map(({ object }) => object)), ({ objectKey }) => objectKey);
}

const KEYS = ['a', 'b', 'b\0', 'b\0v1', 'b\0v2', 'b\0v3', 'c\0v1', 'd\0', 'e', 'e\0v1', 'f', 'f\0'].sort();

const OBJECTS = [
    { objectKey: 'a', master: 'value of a', nullKey: undefined, versions: [] },
    { objectKey: 'b', master: 'value of b', nullKey: 'value of b\0', versions: ['v1', 'v2', 'v3'] },
    { objectKey: 'c', master: undefined, nullKey: undefined, versions: ['v1'] },
    { objectKey: 'd', master: undefined, nullKey: 'value of d\0', versions: [] },
    { objectKey: 'e', master: 'value of e', nullKey: undefined, versions: ['v1'] },
    { objectKey: 'f', master: 'value of f', nullKey: 'value of f\0', versions: [] },
];

describe('ObjectLister', () => {
    it('should list all keys of each object in one chunk if listed in one page', async () => {
        const chunks = await listChunks(createLister(createReader(KEYS, 1000)));
        expect(chunks.map(chunkKeys)).toEqual(OBJECTS.map(object => ({ ...object, isFirst: true, isLast: true })));
        expect(chunks[0].object.master).toEqual({ objectKey: 'a', versionId: undefined, value: 'value of a' });
    });

    it.each(KEYS.map((_, i) => i + 1))('should list the same objects with %i key(s) per page', async limit => {
        const chunks = await listChunks(createLister(createReader(KEYS, limit)));

        const objects = [];
        let previousObject;
        for (const chunk of chunks) {
            const { isFirst, isLast, ...keys } = chunkKeys(chunk);
            const previous = objects[objects.length - 1];
            expect(isFirst).toBe(!previous || previous.isLast);
            if (isFirst) {
                expect(chunk.object).not.toBe(previousObject);
                // the first chunk has a version if the object has any
                const { versions } = OBJECTS[objects.length];
                expect(keys.versions.length > 0).toBe(versions.length > 0);
                expect(chunk.object.latestVersionId).toBe(versions[0]);
                objects.push({ ...keys, isLast });
            } else {
                expect(chunk.object).toBe(previousObject);
                previous.versions.push(...keys.versions);
                previous.isLast = isLast;
            }
            previousObject = chunk.object;
        }
        expect(objects).toEqual(OBJECTS.map(object => ({ ...object, isLast: true })));
    });

    it('should list the first keys of an object ending a page in the next page', async () => {
        const reader = createReader(['a', 'b', 'b\0', 'b\0v1'], 3);
        const lister = createLister(reader);

        const firstPage = await next(lister);
        expect(getObjectKeys(firstPage.chunks)).toEqual(['a']);
        const secondPage = await next(lister);
        expect(reader.listEntries.mock.calls[1].slice(0, 2)).toEqual(['bucket', { vFormat: 'v0', gte: 'b' }]);
        expect(secondPage.chunks.map(chunkKeys)).toEqual([
            {
                objectKey: 'b',
                master: 'value of b',
                nullKey: 'value of b\0',
                versions: ['v1'],
                isFirst: true,
                isLast: false,
            },
        ]);
    });

    it('should list from the given range', async () => {
        const chunks = await listChunks(createLister(createReader(KEYS, 2), { range: { gte: 'e' } }));
        expect(getObjectKeys(chunks)).toEqual(['e', 'f']);
    });

    it('should retry the same page after an error', async () => {
        const reader = createReader(KEYS, 4);
        const lister = createLister(reader);
        const chunks = (await next(lister)).chunks;
        const error = new Error('listing failed');
        reader.listEntries.mockImplementationOnce((bucket, range, cb) => cb(error));

        await expect(next(lister)).rejects.toBe(error);
        chunks.push(...(await listChunks(lister)));

        expect(reader.listEntries.mock.calls[2][1]).toEqual(reader.listEntries.mock.calls[1][1]);
        expect(getObjectKeys(chunks)).toEqual(OBJECTS.map(({ objectKey }) => objectKey));
    });
});
