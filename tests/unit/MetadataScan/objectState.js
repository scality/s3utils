const { findObjectIssues, readObjectState } = require('../../../MetadataScan/objectState');
const { parseKey } = require('../../../MetadataScan/versionedKeys');

/**
 * Create a fake BucketReader listing the given entries
 *
 * @param {object} entries - metadata objects by key
 * @param {function} [onListed] - called with the number of listings done
 * after each of them, to update the entries
 * @return {object} - fake reader
 */
function createReader(entries, onListed = () => {}) {
    let count = 0;
    const listEntries = jest.fn((bucket, params, cb) => {
        const { gte, lt, lte, maxKeys = 1000 } = params;
        const listed = Object.keys(entries)
            .sort()
            .filter(key => key >= gte && (lt === undefined || key < lt) && (lte === undefined || key <= lte))
            .slice(0, maxKeys);
        const page = {
            entries: listed.map(key => ({ ...parseKey(key), value: JSON.stringify(entries[key]) })),
            isTruncated: listed.length >= maxKeys,
            lastKey: listed[listed.length - 1],
        };
        count += 1;
        onListed(count);
        process.nextTick(cb, null, page);
    });
    return { listEntries };
}

function readState(reader, objectKey) {
    return new Promise((resolve, reject) => {
        readObjectState(reader, 'bucket', 'v0', objectKey, (err, state) => (err ? reject(err) : resolve(state)));
    });
}

function getCounters(state) {
    return findObjectIssues('bucket', state).map(({ counter }) => counter);
}

describe('readObjectState', () => {
    const OTHER_OBJECTS = { 'ke': { versionId: 'v0' }, 'key2': { versionId: 'v0' }, 'key2\0v0': { versionId: 'v0' } };

    it('should read all keys of an object in one listing', async () => {
        const reader = createReader({
            ...OTHER_OBJECTS,
            'key': { versionId: 'v1' },
            'key\0': { versionId: 'v3', isNull: true },
            'key\0v1': { versionId: 'v1' },
            'key\0v2': { versionId: 'v2' },
        });
        expect(await readState(reader, 'key')).toEqual({
            objectKey: 'key',
            master: { objectKey: 'key', value: '{"versionId":"v1"}' },
            nullKey: { objectKey: 'key', versionId: 'null', value: '{"versionId":"v3","isNull":true}' },
            latestVersionId: 'v1',
            masterInfo: { versionId: 'v1', isNull: false, isPHD: false },
            hasMasterVersion: true,
        });
        expect(reader.listEntries).toHaveBeenCalledTimes(1);
    });

    it('should find the version of a master key after many more recent versions', async () => {
        const reader = createReader({
            key: { versionId: 'v5' },
            ...Object.fromEntries([1, 2, 3, 4, 5].map(i => [`key\0v${i}`, { versionId: `v${i}` }])),
        });
        const state = await readState(reader, 'key');
        expect(state.hasMasterVersion).toBe(true);
        expect(getCounters(state)).toEqual(['objectsWithMasterNotLatest']);
    });

    it.each([
        ['a version without master key', { 'key\0v1': {} }, ['objectsWithVersionWithoutMaster']],
        ['a master key without version', { key: { versionId: 'v1' } }, ['objectsWithMasterWithoutVersion']],
        ['a deleted object', {}, []],
        ['a PHD', { 'key': { versionId: 'v1', isPHD: true }, 'key\0v2': {} }, []],
        ['a master key with empty metadata', { 'key': {}, 'key\0v2': {} }, []],
        ['a null master key', { key: { versionId: 'v1', isNull: true } }, []],
    ])('should read the state of %s', async (_, entries, counters) => {
        const reader = createReader({ ...OTHER_OBJECTS, ...entries });
        expect(getCounters(await readState(reader, 'key'))).toEqual(counters);
    });

    it('should read the object again if the master key changed while looking for its version', async () => {
        const entries = {
            'key': { versionId: 'v3' },
            'key\0v1': { versionId: 'v1' },
            'key\0v2': { versionId: 'v2' },
            'key\0v3': { versionId: 'v3' },
        };
        const reader = createReader(entries, count => {
            if (count === 1) {
                entries.key = { versionId: 'v1' };
                delete entries['key\0v3'];
            }
        });
        const state = await readState(reader, 'key');
        expect(reader.listEntries).toHaveBeenCalledTimes(3);
        expect(state.masterInfo.versionId).toBe('v1');
        expect(getCounters(state)).toEqual([]);
    });

    it('should give up if the master key changes on each attempt', async () => {
        const entries = { key: { versionId: 'v0' } };
        const reader = createReader(entries, count => {
            entries.key = { versionId: `v${count}` };
        });
        expect(await readState(reader, 'key')).toBe(null);
    });

    it.each([1, 2, 3])('should return the error of listing #%i', async failing => {
        const error = new Error('listing failed');
        const reader = createReader({ key: { versionId: 'v1' } });
        const { listEntries } = reader;
        const list = listEntries.getMockImplementation();
        listEntries.mockImplementation((bucket, params, cb) =>
            listEntries.mock.calls.length === failing ? cb(error) : list(bucket, params, cb),
        );
        await expect(readState(reader, 'key')).rejects.toBe(error);
    });
});
