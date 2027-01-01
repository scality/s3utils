const getObjectURL = require('../../MetadataScan/getObjectURL');
const getBucketdURL = require('../../MetadataScan/getBucketdURL');
const FindDuplicateSproxydKeys = require('../../MetadataScan/FindDuplicateSproxydKeys');
const validateLocations = require('../../MetadataScan/validateLocations');
const { createScanStatus, logProgress, getExitCode } = require('../../metadataScan');

describe('metadataScan', () => {
    test('getObjectURL', () => {
        expect(getObjectURL()).toEqual('s3://');
        expect(getObjectURL('foobucket')).toEqual('s3://foobucket');
        expect(getObjectURL('foobucket', 'fooobject'))
            .toEqual('s3://foobucket/fooobject');
        expect(getObjectURL('foobucket', 'foo?', 'v1  RG'))
            .toEqual('s3://foobucket/foo%3F?versionId=v1%20%20RG');
    });

    test('getBucketdURL', () => {
        expect(getBucketdURL('bucketd:9000', {
            bucket: 'bucket',
            key: 'key',
        })).toEqual('http://bucketd:9000/default/bucket/bucket/key');
        expect(getBucketdURL('bucketd:9000', {
            bucket: 'bucket',
            key: 'key&$@=;:+ ,?\u0000/bar',
        })).toEqual('http://bucketd:9000/default/bucket/bucket/key%26%24%40%3D%3B%3A%2B%20%2C%3F%00%2Fbar');
        expect(getBucketdURL('bucketd:9000', {
            bucket: 'bucket',
            maxKeys: 1000,
            marker: 'key&$@=;:+ ,?\u0000/bar',
        })).toEqual('http://bucketd:9000/default/bucket/bucket?maxKeys=1000'
                    + '&marker=key%26%24%40%3D%3B%3A%2B%20%2C%3F%00%2Fbar');
        expect(getBucketdURL('bucketd:9000', {
            bucket: 'bucket',
            listingType: 'Basic',
            maxKeys: 1000,
            gt: '\x7fVkey\0v1',
            lt: '\x7fW',
        })).toEqual('http://bucketd:9000/default/bucket/bucket?listingType=Basic&maxKeys=1000'
                    + '&gt=%7FVkey%00v1&lt=%7FW');
        expect(getBucketdURL('bucketd:9000', {
            bucket: 'bucket',
            key: 'foo/bar',
            versionId: '99999999999999999999RG001  ',
        })).toEqual('http://bucketd:9000/default/bucket/bucket/foo%2Fbar'
                    + '?versionId=99999999999999999999RG001%20%20');
    });

    test('FindDuplicateSproxydKeys', () => {
        const finder = new FindDuplicateSproxydKeys(5);
        expect(finder.insertVersion('obj1', ['k1', 'k2'])).toEqual(null);

        expect(finder.sproxydKeys).toEqual({ k1: 'obj1', k2: 'obj1' });
        expect(finder.versionsWindow).toEqual({ 0: ['k1', 'k2'] });

        expect(finder.insertVersion('obj2', ['k3'])).toEqual(null);
        expect(finder.insertVersion('obj3', ['k2']))
            .toEqual({ objectId: 'obj1', key: 'k2' });
        expect(finder.insertVersion('obj4', ['k4'])).toEqual(null);
        expect(finder.insertVersion('obj5', ['k1']))
            .toEqual({ objectId: 'obj1', key: 'k1' });
        // "obj1.k1" is now out of the window of 5 objects, so returns null now
        expect(finder.insertVersion('obj6', ['k1'])).toEqual(null);
        // "obj1.k2" is still out of the window
        expect(finder.insertVersion('obj7', ['k2'])).toEqual(null);
        // "obj4.k4" is still in the window, so detected as duplicate
        expect(finder.insertVersion('obj8', ['k5', 'k6', 'k4', 'k7', 'k8']))
            .toEqual({ objectId: 'obj4', key: 'k4' });

        expect(finder.sproxydKeys)
            .toEqual({
                k1: 'obj6',
                k5: 'obj8',
                k6: 'obj8',
                k7: 'obj8',
                k8: 'obj8',
            });
        expect(finder.versionsWindow)
            .toEqual({
                4: ['k1'],
                5: ['k1'],
                6: ['k2'],
                7: ['k5', 'k6', 'k4', 'k7', 'k8'],
            });

        // skipVersion() updates the window...
        expect(finder.skipVersion()).toEqual(null);
        expect(finder.skipVersion()).toEqual(null);
        expect(finder.skipVersion()).toEqual(null);
        expect(finder.insertVersion('obj9', ['k7']))
            .toEqual({ objectId: 'obj8', key: 'k7' });
        // ...hence "obj9.k7" is now out of the window
        expect(finder.insertVersion('obj9', ['k7'])).toEqual(null);

        // only obj9.k7 is now present in the map
        expect(finder.sproxydKeys).toEqual({ k7: 'obj9' });
        expect(finder.versionsWindow).toEqual({ 11: ['k7'], 12: ['k7'] });
    });

    describe('validateLocations', () => {
        const key1 = {
            key: '8df148c188a7369ef6b632b08e9a2a867c065761',
            size: 2097,
            start: 0,
            dataStoreName: 'us-east-1',
            dataStoreType: 'scality',
            dataStoreETag: '1:35bf6d36c0c721deceda5d15fa642a18',
        };
        const key2 = {
            key: '8df148c188a7369ef6b632b08e9a2a867c065762',
            size: 2098,
            start: 0,
            dataStoreName: 'us-east-1',
            dataStoreType: 'scality',
            dataStoreETag: '1:35bf6d36c0c721deceda5d15fa642a19',
        };

        test('should return true for valid locations array', () => {
            const result = validateLocations('s3://bucket/key', [key1]);

            expect(result).toEqual(true);
        });

        test('should return true for multiple valid locations', () => {
            const result = validateLocations('s3://bucket/valid-key', [key1, key2]);

            expect(result).toEqual(true);
        });

        test('should return false for undefined locations', () => {
            const result = validateLocations('s3://bucket/broken-key', undefined);

            expect(result).toEqual(false);
        });

        test('should return false for null locations', () => {
            const result = validateLocations('s3://bucket/null-key', null);

            expect(result).toEqual(false);
        });

        test('should return false for empty array locations', () => {
            const result = validateLocations('s3://bucket/empty-key', []);

            expect(result).toEqual(false);
        });

        test('should return false for non-array locations', () => {
            const result = validateLocations('s3://bucket/string-key', 'not-an-array');

            expect(result).toEqual(false);
        });

        test('should return false for object instead of array', () => {
            const result = validateLocations('s3://bucket/object-key', { key: 'sproxyd-key' });

            expect(result).toEqual(false);
        });
    });
});

// Regression test for the bug where `logProgress` read `status.objectErrors`
// (typo — missing the 's') instead of `status.objectsErrors`. Because
// JSON.stringify drops undefined values, the `errors` field was silently
// missing from the summary log line even when non-404 sproxyd errors had
// been counted. A customer scan with ~27,000 HTTP 422s looked clean as a
// result. The test below sets the counter, calls logProgress, and checks
// the emitted summary contains the expected `errors` value.

describe('metadataScan — summary line emits errors count (S3UTILS-236)', () => {
    let ctx;

    beforeEach(() => {
        // Each test gets its own scan context with counters starting
        // from zero, and a mock logger to inspect what logProgress emits.
        ctx = {
            log: { info: jest.fn() },
            config: {},
            status: createScanStatus({}),
        };
    });

    test('should emit errors count from status.objectsErrors when non-404 sproxyd errors have been counted', () => {
        // Use the customer's actual numbers from the bug report: 59,011
        // objects scanned, 27,152 sproxyd errors.
        ctx.status.objectsScanned = 59011;
        ctx.status.objectsErrors = 27152;

        logProgress(ctx, 'completed scan');

        expect(ctx.log.info).toHaveBeenCalledWith(
            'completed scan',
            expect.objectContaining({
                scanned: { objects: 59011, internalEntries: 0, mpuParts: 0 },
                issues: { objects: { errors: 27152 } },
            }),
        );
    });

    test('should emit empty issues when no issue has been counted', () => {
        ctx.status.objectsScanned = 100;

        logProgress(ctx, 'completed scan');

        expect(ctx.log.info.mock.calls[0][1].issues).toEqual({});
    });

    test('should emit all non-zero issue counters', () => {
        // Counters equal to 0 are not logged, so a misspelled counter
        // would go unnoticed: check that each of them is logged.
        const count = (prefix, names) => {
            for (const name of names) {
                expect(ctx.status[`${prefix}${name}`]).toBe(0);
                ctx.status[`${prefix}${name}`] = 1;
            }
        };
        ctx.config = { checkMissingSproxydKeys: true, locationConfigFile: 'locationConfig.json' };
        ctx.status = createScanStatus(ctx.config);
        count('objects', [
            'WithMissingKeys',
            'WithUnreadableKeys',
            'WithTruncatedMetadata',
            'WithMalformedMetadata',
            'WithDupKeys',
            'WithEmptyMetadata',
            'WithInfiniteVersionIdStub',
            'WithBrokenMetadata',
            'WithVersionWithoutMaster',
            'WithMasterWithoutVersion',
            'WithMasterNotLatest',
            'WithNullMasterAndNullKey',
            'WithNonVersionedMasterAndVersions',
            'WithDupVersionIds',
            'WithTrailingWhitespace',
            'WithUnresolvedLocations',
            'WithLocationTypeMismatch',
            'Errors',
        ]);
        count('internalEntries', [
            'WithTruncatedMetadata',
            'WithMalformedMetadata',
            'WithEmptyMetadata',
            'WithTrailingWhitespace',
            'Errors',
        ]);
        count('mpuParts', [
            'WithTruncatedMetadata',
            'WithMalformedMetadata',
            'WithEmptyMetadata',
            'WithTrailingWhitespace',
            'Errors',
            'WithMissingKeys',
            'WithUnreadableKeys',
            'WithBrokenMetadata',
            'WithUnresolvedLocations',
            'WithLocationTypeMismatch',
        ]);

        logProgress(ctx, 'completed scan');

        const emitted = ctx.log.info.mock.calls[0][1];
        expect(emitted.checkMissingSproxydKeys).toBe(true);
        expect(emitted.issues).toEqual({
            objects: {
                missingKeys: 1,
                unreadableKeys: 1,
                truncatedMetadata: 1,
                malformedMetadata: 1,
                dupKeys: 1,
                emptyMetadata: 1,
                infiniteVersionIdStub: 1,
                brokenMetadata: 1,
                versionWithoutMaster: 1,
                masterWithoutVersion: 1,
                masterNotLatest: 1,
                nullMasterAndNullKey: 1,
                nonVersionedMasterAndVersions: 1,
                dupVersionIds: 1,
                trailingWhitespace: 1,
                unresolvedLocations: 1,
                locationTypeMismatch: 1,
                errors: 1,
            },
            internalEntries: {
                truncatedMetadata: 1,
                malformedMetadata: 1,
                emptyMetadata: 1,
                trailingWhitespace: 1,
                errors: 1,
            },
            mpuParts: {
                truncatedMetadata: 1,
                malformedMetadata: 1,
                emptyMetadata: 1,
                trailingWhitespace: 1,
                errors: 1,
                missingKeys: 1,
                unreadableKeys: 1,
                brokenMetadata: 1,
                unresolvedLocations: 1,
                locationTypeMismatch: 1,
            },
        });
    });
});

describe('metadataScan — getExitCode', () => {
    test('should return 0 when no issue was found', () => {
        const status = createScanStatus({ checkMissingSproxydKeys: true });
        status.objectsScanned = 100;

        expect(getExitCode(status)).toBe(0);
    });

    test('should return the exit code of the highest priority issue found', () => {
        const status = createScanStatus({ checkMissingSproxydKeys: true });
        status.objectsScanned = 100;
        status.objectsErrors = 3;
        status.objectsWithDupKeys = 2;
        status.objectsWithUnreadableKeys = 1;

        // unreadable keys (106) take precedence over duplicate keys
        // (102) and other errors (103)
        expect(getExitCode(status)).toBe(106);
    });
});
