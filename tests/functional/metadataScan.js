const { spawn } = require('child_process');
const crypto = require('crypto');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { PassThrough, Readable } = require('stream');

const { ClassicLevel } = require('classic-level');

const { metadataScan, UsageError, AbortedError } = require('../../metadataScan');
const {
    bucketdHostport,
    uniqueBucketName,
    createBucketWithObjects,
    putObjectMD,
    deleteObjectMD,
    putRawEntries,
    deleteBucket,
    getBucketRaftSession,
} = require('../utils/BucketdSetup');
const FakeSproxyd = require('../utils/FakeSproxyd');
const getObjectURL = require('../../MetadataScan/getObjectURL');

jest.setTimeout(60000);

// minimum size of a listing entry value for bucketd to trim the
// "location" field from it, see arsenal's Extension.trimMetadata()
const TRIM_METADATA_MIN_BLOB_SIZE = 10000;

/**
 * Generate random sproxyd keys
 *
 * @param {number} count - number of keys to generate
 * @return {string[]} - sproxyd keys, made of 38 random hex digits
 * followed by a fixed class of service byte
 */
function newSproxydKeys(count) {
    const keys = [];
    for (let i = 0; i < count; ++i) {
        keys.push(`${crypto.randomBytes(19).toString('hex').toUpperCase()}20`);
    }
    return keys;
}

function locations(sproxydKeys) {
    return sproxydKeys.map((key, i) => ({
        key,
        size: 1,
        start: i,
        dataStoreName: 'us-east-1',
        dataStoreETag: `${i + 1}:0123456789abcdef0123456789abcdef`,
    }));
}

/**
 * Metadata of a regular object (not MPU) stored with the given
 * sproxyd keys
 */
function objectMD(sproxydKeys, extra = {}) {
    return {
        'content-length': sproxydKeys.length,
        'content-md5': '0123456789abcdef0123456789abcdef',
        'location': locations(sproxydKeys),
        ...extra,
    };
}

/**
 * Metadata of an MPU object stored with the given sproxyd keys, one
 * per part
 */
function mpuObjectMD(sproxydKeys, extra = {}) {
    return objectMD(sproxydKeys, {
        'content-md5': `0123456789abcdef0123456789abcdef-${sproxydKeys.length}`,
        ...extra,
    });
}

/**
 * Create a logger capturing all log entries
 *
 * @param {function} [onEntry] - called with each new log entry
 * @return {object} - { logger, entries } where entries is an array
 * of { level, message, data } objects
 */
function createCaptureLogger(onEntry = () => {}) {
    const entries = [];
    const logger = {};
    for (const level of ['trace', 'debug', 'info', 'warn', 'error', 'fatal']) {
        logger[level] = (message, data) => {
            const entry = { level, message, data };
            entries.push(entry);
            onEntry(entry);
        };
    }
    return { logger, entries };
}

function findLogs(entries, message) {
    return entries.filter(entry => entry.message === message);
}

/**
 * Get the list of buckets that a scan started scanning, from its logs
 */
function getScannedBuckets(entries) {
    return findLogs(entries, 'start scanning bucket').map(entry => entry.data.url.slice('s3://'.length).split('/')[0]);
}

describe('metadataScan', () => {
    const fakeSproxyd = new FakeSproxyd();
    let sproxydHostport;
    let createdBuckets;

    /**
     * Create a bucket with objects, deleted after the test
     *
     * @param {object} objects - see createBucketWithObjects()
     * @param {object} [options] - see createBucket(): without a
     * "vFormat" option, the format is the default one of the
     * environment. Note that in v0 format, getting a PHD master key
     * returns 404, and makes repd repair it, deleting it if there is
     * no version left.
     * @return {Promise<string>} - bucket name
     */
    async function setupBucket(objects, options) {
        const bucket = uniqueBucketName('metadatascan');
        createdBuckets.push(bucket);
        await createBucketWithObjects(bucket, objects, options);
        return bucket;
    }

    function getScanEnv() {
        return {
            BUCKETD_HOSTPORT: bucketdHostport,
            SPROXYD_HOSTPORT: sproxydHostport,
        };
    }

    /**
     * Run a scan with the given command-line options, against bucketd
     * and the fake sproxyd
     *
     * @param {string[]} args - command-line options
     * @param {object} [params] - extra metadataScan() parameters
     * @return {Promise<object>} - { status, exitCode, logs }
     */
    async function runScan(args, params = {}) {
        const { logger, entries } = createCaptureLogger();
        const { status, exitCode } = await metadataScan({
            argv: ['node', 'metadataScan.js', ...args],
            env: getScanEnv(),
            logger,
            ...params,
        });
        return { status, exitCode, logs: entries };
    }

    beforeAll(async () => {
        sproxydHostport = await fakeSproxyd.start();
    });

    afterAll(async () => {
        await fakeSproxyd.stop();
    });

    beforeEach(() => {
        createdBuckets = [];
        fakeSproxyd.reset();
    });

    afterEach(async () => {
        for (const bucket of createdBuckets) {
            await deleteBucket(bucket);
        }
    });

    describe('options', () => {
        it('should reject with a UsageError when no source of objects is given', async () => {
            await expect(runScan([])).rejects.toThrow(UsageError);
        });

        it('should reject with a UsageError when --from-url does not start with s3://', async () => {
            const promise = runScan(['--buckets', 'bucket1', '--from-url', 'http://bucket1/key']);
            await expect(promise).rejects.toThrow(UsageError);
            await expect(promise).rejects.toThrow('FROM_URL must start with "s3://"');
        });

        it('should reject with a UsageError when the --from-url bucket is not in --buckets', async () => {
            const promise = runScan(['--buckets', 'bucket1,bucket2', '--from-url', 's3://bucket3/key']);
            await expect(promise).rejects.toThrow(UsageError);
            await expect(promise).rejects.toThrow('FROM_URL bucket bucket3 is not in BUCKETS');
        });

        it.each([
            ['a version ID', 's3://bucket1/key?versionId=v1'],
            ['a raw versioned key', 's3://bucket1/key%00v1'],
        ])('should reject with a UsageError when --from-url has %s', async (_, fromUrl) => {
            const promise = runScan(['--buckets', 'bucket1', '--from-url', fromUrl]);
            await expect(promise).rejects.toThrow(UsageError);
            await expect(promise).rejects.toThrow('FROM_URL must be the URL of an object, without version ID');
        });
    });

    describe('abort signal', () => {
        const abortReason = new Error('scan aborted by test');
        let abortController;

        beforeEach(() => {
            abortController = new AbortController();
        });

        function abort() {
            abortController.abort(abortReason);
        }

        /**
         * Run a scan expected to be aborted, then wait a bit after
         * its promise got rejected, to catch any scan activity
         * continuing in the background
         *
         * @param {string[]} args - command-line options
         * @param {object} [params] - extra metadataScan() parameters
         * @param {function} [onLogEntry] - called with each log entry
         * @return {Promise<object>} - { logs, logsAfterReject,
         * sproxydRequestsAfterReject }
         */
        async function runAbortedScan(args, params = {}, onLogEntry = undefined) {
            const { logger, entries } = createCaptureLogger(onLogEntry);
            const promise = metadataScan({
                argv: ['node', 'metadataScan.js', ...args],
                env: getScanEnv(),
                logger,
                signal: abortController.signal,
                ...params,
            });
            await expect(promise).rejects.toBe(abortReason);
            const nLogs = entries.length;
            const nSproxydRequests = fakeSproxyd.requests.length;
            await new Promise(resolve => setTimeout(resolve, 500));
            return {
                logs: entries,
                logsAfterReject: entries.slice(nLogs),
                sproxydRequestsAfterReject: fakeSproxyd.requests.slice(nSproxydRequests),
            };
        }

        /**
         * Check that an aborted scan stopped cleanly: its last status
         * was logged once, and requests failing because of the abort
         * were not reported as errors
         *
         * @param {object[]} logs - scan logs
         * @return {object} - data of the "last status" log entry
         */
        function expectStoppedCleanly(logs) {
            const messages = logs.map(entry => entry.message);
            expect(messages).not.toContain('completed scan');
            expect(logs.filter(entry => entry.level === 'error')).toEqual([]);
            const stoppingIndex = messages.indexOf('stopping execution');
            expect(stoppingIndex).not.toBe(-1);
            const lastStatusLogs = findLogs(logs, 'last status');
            expect(lastStatusLogs).toHaveLength(1);
            expect(messages.indexOf('last status')).toBeGreaterThan(stoppingIndex);
            expect(lastStatusLogs[0].data.issues).toEqual({});
            return lastStatusLogs[0].data;
        }

        it('should reject with the abort reason when the signal is already aborted', async () => {
            abort();
            const { logs } = await runAbortedScan(['--buckets', 'bucket1']);
            expect(logs).toEqual([]);
        });

        it('should stop a scan waiting for input from stdin', async () => {
            const bucket = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });
            // input stream that is never ended, so that the scan
            // keeps running until aborted
            const stdin = new PassThrough();
            stdin.write(`${JSON.stringify({ bucket, key: 'object' })}\n`);

            // abort on the first progress update, to make sure the
            // scan is running
            const { logs, logsAfterReject } = await runAbortedScan(
                ['--keys-from-stdin', '--log-progress-interval', '1'],
                { stdin },
                entry => {
                    if (entry.message === 'progress update') {
                        abort();
                    }
                },
            );

            expect(logsAfterReject).toEqual([]);
            expect(stdin.listenerCount('data')).toBe(0);
            const lastStatus = expectStoppedCleanly(logs);
            expect(lastStatus.scanned.objects).toBe(1);
            // not interrupted by a process signal
            expect(findLogs(logs, 'stopping execution')[0].data.reason).toBeUndefined();
        });

        it('should log the reason of an abort with an AbortedError', async () => {
            const bucket = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });
            const stdin = new PassThrough();
            stdin.write(`${JSON.stringify({ bucket, key: 'object' })}\n`);
            const { logger, entries } = createCaptureLogger(entry => {
                if (entry.message === 'progress update') {
                    abortController.abort(new AbortedError('interrupted by signal SIGTERM'));
                }
            });

            const promise = metadataScan({
                argv: ['node', 'metadataScan.js', '--keys-from-stdin', '--log-progress-interval', '1'],
                env: getScanEnv(),
                logger,
                signal: abortController.signal,
                stdin,
            });
            await expect(promise).rejects.toThrow(AbortedError);

            expectStoppedCleanly(entries);
            expect(findLogs(entries, 'stopping execution')[0].data.reason).toBe('interrupted by signal SIGTERM');
        });

        it('should stop a bucket scan with sproxyd checks in flight', async () => {
            const bucketObjects = () => {
                const objects = {};
                for (let i = 0; i < 10; ++i) {
                    objects[`object${i}`] = objectMD(newSproxydKeys(1));
                }
                return objects;
            };
            const bucket1 = await setupBucket(bucketObjects());
            const bucket2 = await setupBucket(bucketObjects());
            fakeSproxyd.holdRequests(abort);

            const { logs, logsAfterReject, sproxydRequestsAfterReject } = await runAbortedScan([
                '--buckets',
                `${bucket1},${bucket2}`,
                '--check-missing-sproxyd-keys',
                '--listing-limit',
                '4',
                '--workers',
                '2',
            ]);

            // neither the other objects of the listing page, the
            // next listing pages nor the next bucket are scanned
            expect(sproxydRequestsAfterReject).toEqual([]);
            expect(logsAfterReject).toEqual([]);
            const headRequests = fakeSproxyd.requests.filter(request => request.startsWith('HEAD '));
            expect(headRequests.length).toBeGreaterThanOrEqual(1);
            expect(headRequests.length).toBeLessThanOrEqual(2);
            expect(getScannedBuckets(logs)).toEqual([bucket1]);
            const lastStatus = expectStoppedCleanly(logs);
            expect(lastStatus.scanned.objects).toBe(0);
            // the last status keeps the position where the scan stopped
            expect(lastStatus.url).toBe(`s3://${bucket1}`);
        });

        it('should stop a scan from stdin with sproxyd checks in flight', async () => {
            const objects = {};
            for (let i = 0; i < 10; ++i) {
                objects[`object${i}`] = objectMD(newSproxydKeys(1));
            }
            const bucket = await setupBucket(objects);
            // input stream that is never ended, with more objects
            // than the number of workers
            const stdin = new PassThrough();
            for (const key of Object.keys(objects)) {
                stdin.write(`${JSON.stringify({ bucket, key })}\n`);
            }
            fakeSproxyd.holdRequests(abort);

            const { logs, logsAfterReject, sproxydRequestsAfterReject } = await runAbortedScan(
                ['--keys-from-stdin', '--check-missing-sproxyd-keys', '--workers', '2'],
                { stdin },
            );

            expect(sproxydRequestsAfterReject).toEqual([]);
            expect(logsAfterReject).toEqual([]);
            const headRequests = fakeSproxyd.requests.filter(request => request.startsWith('HEAD '));
            expect(headRequests.length).toBeGreaterThanOrEqual(1);
            expect(headRequests.length).toBeLessThanOrEqual(2);
            expect(stdin.listenerCount('data')).toBe(0);
            const lastStatus = expectStoppedCleanly(logs);
            expect(lastStatus.scanned.objects).toBe(0);
        });
    });

    describe('command-line', () => {
        let cliProcess;
        afterEach(done => {
            const p = cliProcess;
            cliProcess = undefined;

            if (p && p.exitCode === null && p.signalCode === null) {
                p.once('exit', () => done());
                p.kill('SIGKILL');
            } else {
                done();
            }
        });

        it('should exit with 128 + signal number when interrupted by SIGTERM', async () => {
            const bucket = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });
            const child = spawn(
                process.execPath,
                [path.join(__dirname, '../../metadataScan.js'), '--keys-from-stdin', '--log-progress-interval', '1'],
                {
                    env: { ...process.env, ...getScanEnv() },
                    stdio: ['pipe', 'pipe', 'inherit'],
                },
            );
            cliProcess = child;

            // stdin is never ended, so that the scan keeps running
            // until interrupted
            child.stdin.write(`${JSON.stringify({ bucket, key: 'object' })}\n`);
            const logs = [];
            let buffered = '';
            child.stdout.on('data', data => {
                buffered += data.toString();
                const lines = buffered.split('\n');
                buffered = lines.pop();
                for (const line of lines) {
                    let entry;
                    try {
                        entry = JSON.parse(line);
                    } catch {
                        // ignore non-JSON lines
                        continue;
                    }
                    logs.push(entry);
                    if (entry.message === 'progress update') {
                        child.kill('SIGTERM');
                    }
                }
            });
            const [code, signal] = await new Promise(resolve => {
                child.on('exit', (exitCode, exitSignal) => resolve([exitCode, exitSignal]));
            });

            expect(signal).toBeNull();
            expect(code).toBe(143);
            const stoppingLogs = logs.filter(entry => entry.message === 'stopping execution');
            expect(stoppingLogs).toHaveLength(1);
            expect(stoppingLogs[0].reason).toBe('interrupted by signal SIGTERM');
            expect(logs.filter(entry => entry.message === 'last status')).toHaveLength(1);
        });
    });

    describe('bucket scan', () => {
        it('should scan a bucket without issue', async () => {
            const [key1, key2, key3, key4] = newSproxydKeys(4);
            const bucket = await setupBucket({
                'regular': objectMD([key1]),
                'empty': objectMD([], { 'content-length': 0, 'location': null }),
                'phd': objectMD([key2], { isPHD: true }),
                // master key of a versioned object, along with its
                // versioned key, which must not be counted twice
                'versioned': objectMD([key3], { versionId: 'v2' }),
                'versioned\0v1': objectMD([key4], { versionId: 'v1' }),
                'versioned\0v2': objectMD([key3], { versionId: 'v2' }),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                // regular, empty, versioned (master) and versioned\0v1
                objectsScanned: 4,
                objectsSkipped: 0,
                objectsWithDupKeys: 0,
                objectsWithEmptyMetadata: 0,
                objectsWithBrokenMetadata: 0,
                objectsErrors: 0,
            });
            expect(logs.filter(entry => entry.level === 'error')).toEqual([]);
            const summary = findLogs(logs, 'completed scan');
            expect(summary).toHaveLength(1);
            expect(summary[0].data).toEqual({
                scanned: { objects: 4, internalEntries: 0, mpuParts: 0 },
                skipped: { objects: 0 },
                withKeysNotOnSproxyd: { objects: 0, mpuParts: 0 },
                // key3 is counted once, and key2 of the PHD is not
                keysPerLocation: { objects: { 'us-east-1': 3 }, mpuParts: {} },
                checkMissingSproxydKeys: false,
                issues: {},
                url: 's3://',
            });
        });

        it('should warn about buckets not in the v0 versioning key format', async () => {
            const [key1, key2] = newSproxydKeys(2);
            const v0Bucket = await setupBucket({ obj: objectMD([key1]) }, { vFormat: 'v0' });
            const v1Bucket = await setupBucket({ obj: objectMD([key2]) }, { vFormat: 'v1' });

            const { status, exitCode, logs } = await runScan(['--buckets', `${v0Bucket},${v1Bucket}`]);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsErrors: 0,
            });
            expect(logs.filter(entry => entry.level === 'warn')).toEqual([
                {
                    level: 'warn',
                    message: 'bucket not in v0 versioning key format: noncurrent versions are not scanned',
                    data: { bucket: v1Bucket, vFormat: 'v1' },
                },
            ]);
        });

        it('should detect sproxyd keys shared by multiple objects', async () => {
            const [sharedKey, otherKey] = newSproxydKeys(2);
            const bucket = await setupBucket({
                object1: objectMD([sharedKey]),
                object2: objectMD([otherKey, sharedKey]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(102);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithDupKeys: 1,
            });
            const dupLogs = findLogs(logs, 'duplicate sproxyd key found');
            expect(dupLogs).toHaveLength(1);
            expect(dupLogs[0].data.sproxydKey).toBe(sharedKey);
            expect([dupLogs[0].data.objectUrl, dupLogs[0].data.objectUrl2].sort()).toEqual([
                `s3://${bucket}/object1`,
                `s3://${bucket}/object2`,
            ]);
        });

        it('should detect objects with empty metadata', async () => {
            const bucket = await setupBucket({
                'empty-md': '{}',
                'regular': objectMD(newSproxydKeys(1)),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(104);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithEmptyMetadata: 1,
            });
            const emptyLogs = findLogs(logs, 'object with empty metadata found');
            expect(emptyLogs).toHaveLength(1);
            expect(emptyLogs[0].data.objectUrl).toBe(`s3://${bucket}/empty-md`);
        });

        it('should detect objects with only an infinite version ID and isNull in metadata', async () => {
            const [key1, key2] = newSproxydKeys(2);
            const stubMD = { versionId: '99999999999999999999RG001  ', isNull: true };
            const bucket = await setupBucket({
                // each stored entry is reported
                'stub': stubMD,
                'stub\u000099999999999999999999RG001  ': stubMD,
                // other versions of the same object are scanned normally
                'stub\0v1': objectMD([key1], { versionId: 'v1' }),
                'regular': objectMD([key2]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(111);
            expect(status).toMatchObject({
                objectsScanned: 4,
                objectsWithInfiniteVersionIdStub: 2,
                objectsWithBrokenMetadata: 0,
                objectsErrors: 0,
            });
            const stubLogs = findLogs(logs, 'object with only an infinite version ID and isNull in metadata found');
            expect(stubLogs.map(entry => entry.data)).toEqual([
                { objectUrl: `s3://${bucket}/stub`, versionId: '99999999999999999999RG001  ' },
                {
                    objectUrl: `s3://${bucket}/stub?versionId=99999999999999999999RG001%20%20`,
                    versionId: '99999999999999999999RG001  ',
                },
            ]);
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD ')).sort()).toEqual(
                [key1, key2].map(key => `HEAD /${fakeSproxyd.alias}/${key}`).sort(),
            );
        });

        it('should detect objects with truncated or malformed metadata', async () => {
            const [key1, key2, key3, key4, key5] = newSproxydKeys(5);
            const truncatedMD = JSON.stringify(objectMD([key1])).slice(0, 40);
            const bucket = await setupBucket({
                'truncated': truncatedMD,
                'invalid': `${JSON.stringify(objectMD([key2]))}}`,
                'not-object': JSON.stringify([objectMD([key2])]),
                // the versioned key of a master key with truncated
                // metadata is scanned on its own, and not reported
                // as without master key
                'versioned': JSON.stringify(objectMD([key3], { versionId: 'v1' })).slice(0, -10),
                'versioned\0v1': objectMD([key3], { versionId: 'v1' }),
                // shares a key with the object with malformed metadata,
                // which is not checked for duplicates
                'regular': objectMD([key4, key2]),
                'regular2': objectMD([key5]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            // truncated metadata take precedence in the exit code
            expect(exitCode).toBe(108);
            expect(status).toMatchObject({
                objectsScanned: 7,
                objectsWithTruncatedMetadata: 2,
                objectsWithMalformedMetadata: 2,
                objectsWithDupKeys: 0,
                objectsWithVersionWithoutMaster: 0,
                objectsErrors: 0,
            });
            const truncatedLogs = findLogs(logs, 'object with truncated metadata found');
            expect(truncatedLogs.map(entry => entry.data.objectUrl).sort()).toEqual([
                `s3://${bucket}/truncated`,
                `s3://${bucket}/versioned`,
            ]);
            expect(truncatedLogs.find(entry => entry.data.objectUrl === `s3://${bucket}/truncated`).data).toEqual({
                objectUrl: `s3://${bucket}/truncated`,
                metadataSize: 40,
                error: { message: expect.any(String) },
            });
            const malformedLogs = findLogs(logs, 'object with malformed metadata found');
            expect(malformedLogs.map(entry => entry.data.objectUrl).sort()).toEqual([
                `s3://${bucket}/invalid`,
                `s3://${bucket}/not-object`,
            ]);
            expect(
                malformedLogs.find(entry => entry.data.objectUrl === `s3://${bucket}/not-object`).data.error,
            ).toEqual({
                message: 'metadata is an array, not a JSON object',
            });
            // only the valid metadata had their sproxyd keys checked
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD ')).sort()).toEqual(
                [key3, key4, key2, key5].map(key => `HEAD /${fakeSproxyd.alias}/${key}`).sort(),
            );
            const summary = findLogs(logs, 'completed scan');
            expect(summary).toHaveLength(1);
            expect(summary[0].data.issues).toEqual({
                objects: { truncatedMetadata: 2, malformedMetadata: 2 },
            });
        });

        it('should detect objects with trailing whitespace in metadata and still check them', async () => {
            const [key1, key2, key3] = newSproxydKeys(3);
            const bigObjectKeys = newSproxydKeys(200);
            const bigObjectMD = `${JSON.stringify(mpuObjectMD(bigObjectKeys, { versionId: 'v1' }))}\n`;
            expect(bigObjectMD.length).toBeGreaterThanOrEqual(TRIM_METADATA_MIN_BLOB_SIZE);
            const bucket = await setupBucket(
                {
                    'trailing-newline': `${JSON.stringify(objectMD([key1]))}\n`,
                    // the versioned key is skipped as already processed
                    // as the master key, but still checked as a stored
                    // entry of its own
                    'versioned': `${JSON.stringify(objectMD([key2], { versionId: 'v1' }))}\r\n`,
                    'versioned\0v1': `${JSON.stringify(objectMD([key2], { versionId: 'v1' }))} `,
                    // reported once, whether from the listing entry or
                    // from the fetched metadata if trimmed from the listing
                    'big-mpu': bigObjectMD,
                    'big-mpu\0v1': bigObjectMD,
                    'regular': objectMD([key3]),
                },
                { vFormat: 'v0' },
            );

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(110);
            expect(status).toMatchObject({
                objectsScanned: 4,
                objectsWithTrailingWhitespace: 5,
                objectsWithTruncatedMetadata: 0,
                objectsWithMalformedMetadata: 0,
                objectsErrors: 0,
            });
            const whitespaceLogs = findLogs(logs, 'object with trailing whitespace in metadata found');
            expect(whitespaceLogs.map(entry => entry.data.objectUrl).sort()).toEqual(
                [
                    `s3://${bucket}/trailing-newline`,
                    `s3://${bucket}/versioned`,
                    `s3://${bucket}/versioned?versionId=v1`,
                    `s3://${bucket}/big-mpu`,
                    `s3://${bucket}/big-mpu?versionId=v1`,
                ].sort(),
            );
            // objects with trailing whitespace had their sproxyd keys checked
            const checkedKeys = fakeSproxyd.requests.filter(req => req.startsWith('HEAD '));
            for (const key of [key1, key2, bigObjectKeys[0]]) {
                expect(checkedKeys).toContain(`HEAD /${fakeSproxyd.alias}/${key}`);
            }
        });

        it('should exit with 109 when only finding malformed metadata', async () => {
            const bucket = await setupBucket({
                invalid: '{"content-length":1 "location":[]}',
                regular: objectMD(newSproxydKeys(1)),
            });

            const { status, exitCode } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(109);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithTruncatedMetadata: 0,
                objectsWithMalformedMetadata: 1,
            });
        });

        it('should detect objects with broken locations', async () => {
            const [key1, key2] = newSproxydKeys(2);
            const bucket = await setupBucket({
                'empty-location': objectMD([key1], { location: [] }),
                'non-array-location': objectMD([key1], { location: { key: key1 } }),
                'regular': objectMD([key2]),
            });

            const { status, exitCode } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(105);
            expect(status).toMatchObject({
                objectsScanned: 3,
                objectsWithBrokenMetadata: 2,
            });
        });

        it('should detect master keys with a duplicate "versionId" field', async () => {
            const [key1, key2] = newSproxydKeys(2);
            // raw JSON holding two "versionId" fields, the first one
            // being the legit one
            const dupVersionIdMD = JSON.stringify(objectMD([key1], { versionId: 'v2' })).replace(
                /}$/,
                ',"versionId":"v1"}',
            );
            const bucket = await setupBucket({
                'versioned': dupVersionIdMD,
                'versioned\0v1': objectMD([key2], { versionId: 'v1' }),
                'versioned\0v2': objectMD([key1], { versionId: 'v2' }),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(107);
            expect(status).toMatchObject({
                // versioned (master) and versioned\0v1: the first
                // "versionId" is used to skip versioned\0v2
                objectsScanned: 2,
                objectsWithDupKeys: 0,
                objectsWithDupVersionIds: 1,
            });
            const dupLogs = findLogs(logs, 'object master metadata with duplicate "versionId" field found');
            expect(dupLogs.map(entry => entry.data)).toEqual([
                {
                    objectUrl: `s3://${bucket}/versioned`,
                    firstVersionId: 'v2',
                    versionedKeyUrl: `s3://${bucket}/versioned?versionId=v2`,
                },
            ]);
        });

        it('should detect a duplicate "versionId" field in fetched master key metadata', async () => {
            const noLocationMD = objectMD(newSproxydKeys(1), { versionId: 'v1' });
            delete noLocationMD.location;
            const bucket = await setupBucket(
                {
                    // fetched as its location may have been trimmed from
                    // the listing, and reported once
                    'no-location': JSON.stringify(noLocationMD).replace(/}$/, ',"versionId":"v2"}'),
                    // skipped, as the first version ID is kept before
                    // fetching the metadata of the master key
                    'no-location\0v1': noLocationMD,
                },
                { vFormat: 'v0' },
            );

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            // the fetched metadata have no location either, as it was
            // never stored, so they are reported as broken metadata,
            // which take precedence in the exit code
            expect(exitCode).toBe(105);
            expect(status).toMatchObject({
                objectsScanned: 1,
                objectsWithDupVersionIds: 1,
                objectsWithBrokenMetadata: 1,
            });
            const dupLogs = findLogs(logs, 'object master metadata with duplicate "versionId" field found');
            expect(dupLogs.map(entry => entry.data)).toEqual([
                {
                    objectUrl: `s3://${bucket}/no-location`,
                    firstVersionId: 'v1',
                    versionedKeyUrl: `s3://${bucket}/no-location?versionId=v1`,
                },
            ]);
        });

        it('should detect objects with a missing or invalid content-length', async () => {
            const [key1, key2, key3, key4] = newSproxydKeys(4);
            const noContentLengthMD = objectMD([key1]);
            delete noContentLengthMD['content-length'];
            const bucket = await setupBucket({
                'no-content-length': noContentLengthMD,
                'string-content-length': objectMD([key2], { 'content-length': '1' }),
                'negative-content-length': objectMD([key3], { 'content-length': -1 }),
                // PHDs have no content-length
                'phd': { isPHD: true },
                'regular': objectMD([key4]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(105);
            expect(status).toMatchObject({
                objectsScanned: 4,
                objectsWithBrokenMetadata: 3,
            });
            expect(findLogs(logs, 'object with missing content-length found').map(entry => entry.data)).toEqual([
                { objectUrl: `s3://${bucket}/no-content-length` },
            ]);
            expect(
                findLogs(logs, 'object with invalid content-length found')
                    .map(entry => entry.data)
                    .sort((a, b) => a.objectUrl.localeCompare(b.objectUrl)),
            ).toEqual([
                { objectUrl: `s3://${bucket}/negative-content-length`, contentLength: -1 },
                { objectUrl: `s3://${bucket}/string-content-length`, contentLength: '1' },
            ]);
            // the locations of objects with broken metadata are not checked
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD '))).toEqual([
                `HEAD /${fakeSproxyd.alias}/${key4}`,
            ]);
        });

        it('should detect objects with versioned keys but no master key', async () => {
            const [key1, key2, key3] = newSproxydKeys(3);
            const bucket = await setupBucket(
                {
                    'orphan\0v1': objectMD([key1], { versionId: 'v1' }),
                    'orphan\0v2': objectMD([key2], { versionId: 'v2' }),
                    'versioned': objectMD([key3], { versionId: 'v1' }),
                    'versioned\0v1': objectMD([key3], { versionId: 'v1' }),
                },
                { vFormat: 'v0' },
            );

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(112);
            expect(status).toMatchObject({
                // both versions of "orphan" and "versioned"
                objectsScanned: 3,
                objectsWithVersionWithoutMaster: 1,
            });
            expect(findLogs(logs, 'object versioned key without master key found').map(entry => entry.data)).toEqual([
                {
                    objectUrl: `s3://${bucket}/orphan`,
                    versionedKeyUrl: `s3://${bucket}/orphan?versionId=v1`,
                },
            ]);

            // a versioned key not listed first is reported across listings
            const pagedScan = await runScan(['--buckets', bucket, '--listing-limit', '1']);
            expect(pagedScan.status).toEqual(status);
        });

        it('should detect master keys without versioned key of their version', async () => {
            const keys = newSproxydKeys(9);
            const objects = {
                // only an older versioned key: more recent versions have
                // smaller version IDs
                'deleted': objectMD([keys[0]], { versionId: 'v1' }),
                'deleted\0v2': objectMD([keys[1]], { versionId: 'v2' }),
                // no versioned key
                'lonely': objectMD([keys[2]], { versionId: 'v1' }),
                // only a newer versioned key: also not of the latest version
                'newer-only': objectMD([keys[7]], { versionId: 'v2' }),
                'newer-only\0v1': objectMD([keys[8]], { versionId: 'v1' }),
                // not to be reported: no version ID, null version or PHD
                'non-versioned': objectMD([keys[3]]),
                'null': objectMD([keys[4]], { versionId: 'v1', isNull: true }),
                'phd': { isPHD: true, versionId: 'v1' },
                'versioned': objectMD([keys[5]], { versionId: 'v1' }),
                'versioned\0v1': objectMD([keys[5]], { versionId: 'v1' }),
                // no versioned key, ending the bucket
                'zz-last': objectMD([keys[6]], { versionId: 'v1' }),
            };
            const bucket = await setupBucket(objects, { vFormat: 'v0' });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(113);
            expect(status).toMatchObject({
                objectsWithVersionWithoutMaster: 0,
                objectsWithMasterWithoutVersion: 4,
                objectsWithMasterNotLatest: 1,
            });
            expect(findLogs(logs, 'object master key without versioned key found').map(entry => entry.data)).toEqual([
                { objectUrl: `s3://${bucket}/deleted`, versionId: 'v1' },
                { objectUrl: `s3://${bucket}/lonely`, versionId: 'v1' },
                { objectUrl: `s3://${bucket}/newer-only`, versionId: 'v2' },
                { objectUrl: `s3://${bucket}/zz-last`, versionId: 'v1' },
            ]);
            expect(
                findLogs(logs, 'object master key not of the latest version found').map(entry => entry.data),
            ).toEqual([
                {
                    objectUrl: `s3://${bucket}/newer-only`,
                    versionId: 'v2',
                    latestVersionedKeyUrl: `s3://${bucket}/newer-only?versionId=v1`,
                },
            ]);

            // master keys ending a listing page wait for the next one
            for (const listingLimit of ['1', '2']) {
                const pagedScan = await runScan(['--buckets', bucket, '--listing-limit', listingLimit]);
                expect(pagedScan.status).toEqual(status);
            }

            // only checked in v0 buckets
            const v1Bucket = await setupBucket(objects, { vFormat: 'v1' });
            const v1Scan = await runScan(['--buckets', v1Bucket]);
            expect(v1Scan.status.objectsWithMasterWithoutVersion).toBe(0);
        });

        it('should detect master keys not of the latest version', async () => {
            const keys = newSproxydKeys(7);
            const objects = {
                // a newer versioned key is listed before the one of
                // the master key
                'not-latest': objectMD([keys[0]], { versionId: 'v2' }),
                'not-latest\0v1': objectMD([keys[1]], { versionId: 'v1' }),
                'not-latest\0v2': objectMD([keys[0]], { versionId: 'v2' }),
                // a null version followed by a newer versioned key
                'null-not-latest': objectMD([keys[5]], { versionId: 'v2', isNull: true }),
                'null-not-latest\0v1': objectMD([keys[6]], { versionId: 'v1' }),
                // the null key of a null version is listed before the
                // versioned key of the master key
                'null-key': objectMD([keys[2]], { versionId: 'v2' }),
                'null-key\0': objectMD([keys[3]], { versionId: 'v3', isNull: true, isNull2: true }),
                'null-key\0v2': objectMD([keys[2]], { versionId: 'v2' }),
                'versioned': objectMD([keys[4]], { versionId: 'v1' }),
                'versioned\0v1': objectMD([keys[4]], { versionId: 'v1' }),
            };
            const bucket = await setupBucket(objects, { vFormat: 'v0' });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(114);
            expect(status).toMatchObject({
                objectsWithMasterWithoutVersion: 0,
                objectsWithMasterNotLatest: 2,
                objectsWithNullMasterAndNullKey: 0,
            });
            expect(
                findLogs(logs, 'object master key not of the latest version found').map(entry => entry.data),
            ).toEqual([
                {
                    objectUrl: `s3://${bucket}/not-latest`,
                    versionId: 'v2',
                    latestVersionedKeyUrl: `s3://${bucket}/not-latest?versionId=v1`,
                },
                {
                    objectUrl: `s3://${bucket}/null-not-latest`,
                    versionId: 'v2',
                    latestVersionedKeyUrl: `s3://${bucket}/null-not-latest?versionId=v1`,
                },
            ]);

            for (const listingLimit of ['1', '2']) {
                const pagedScan = await runScan(['--buckets', bucket, '--listing-limit', listingLimit]);
                expect(pagedScan.status).toEqual(status);
            }
        });

        it('should detect non-versioned master keys with versioned keys', async () => {
            const keys = newSproxydKeys(6);
            const bucket = await setupBucket(
                {
                    // followed by versioned keys: reported once
                    'with-versions': objectMD([keys[0]]),
                    'with-versions\0v1': objectMD([keys[1]], { versionId: 'v1' }),
                    'with-versions\0v2': objectMD([keys[2]], { versionId: 'v2' }),
                    // followed by a null key
                    'with-null-key': objectMD([keys[3]]),
                    'with-null-key\0': objectMD([keys[4]], { versionId: 'v1', isNull: true, isNull2: true }),
                    // not to be reported: no versioned key
                    'alone': objectMD([keys[5]]),
                },
                { vFormat: 'v0' },
            );

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(116);
            expect(status).toMatchObject({
                objectsWithMasterWithoutVersion: 0,
                objectsWithNonVersionedMasterAndVersions: 2,
            });
            expect(
                findLogs(logs, 'object non-versioned master key with versioned keys found').map(entry => entry.data),
            ).toEqual([
                {
                    objectUrl: `s3://${bucket}/with-null-key`,
                    versionedKeyUrl: `s3://${bucket}/with-null-key?versionId=null`,
                },
                {
                    objectUrl: `s3://${bucket}/with-versions`,
                    versionedKeyUrl: `s3://${bucket}/with-versions?versionId=v1`,
                },
            ]);
        });

        it('should detect master keys of null versions with a null key', async () => {
            const [key1, key2] = newSproxydKeys(2);
            const bucket = await setupBucket(
                {
                    'null-master': objectMD([key1], { versionId: 'v2', isNull: true }),
                    'null-master\0': objectMD([key2], { versionId: 'v1', isNull: true, isNull2: true }),
                },
                { vFormat: 'v0' },
            );

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(115);
            expect(status).toMatchObject({
                objectsWithMasterWithoutVersion: 0,
                objectsWithMasterNotLatest: 0,
                objectsWithNullMasterAndNullKey: 1,
            });
            expect(findLogs(logs, 'object null master key with a null key found').map(entry => entry.data)).toEqual([
                {
                    objectUrl: `s3://${bucket}/null-master`,
                    versionId: 'v2',
                    nullKeyUrl: `s3://${bucket}/null-master?versionId=null`,
                },
            ]);
        });

        it('should only report issues of keys still found when checking them again', async () => {
            const keys = newSproxydKeys(2);
            const bucket = await setupBucket(
                {
                    'fixed\0v1': objectMD([keys[0]], { versionId: 'v1' }),
                    'orphan\0v1': objectMD([keys[1]], { versionId: 'v1' }),
                },
                { vFormat: 'v0' },
            );
            // the keys are listed before sproxyd keys are checked: write
            // the missing master key in the meantime
            fakeSproxyd.holdRequests(async (req, res) => {
                await putObjectMD(bucket, 'fixed', objectMD([keys[0]], { versionId: 'v1' }));
                res.writeHead(200).end();
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(112);
            expect(status).toMatchObject({ objectsScanned: 2, objectsWithVersionWithoutMaster: 1 });
            expect(
                findLogs(logs, 'object versioned key without master key found').map(entry => entry.data.objectUrl),
            ).toEqual([`s3://${bucket}/orphan`]);
        });

        it('should count null versions stored both in master and versioned keys', async () => {
            const keys = newSproxydKeys(5);
            const bucket = await setupBucket(
                {
                    // counted
                    'null-dup1': objectMD([keys[0]], { versionId: 'v1', isNull: true }),
                    'null-dup1\0v1': objectMD([keys[0]], { versionId: 'v1', isNull: true }),
                    'null-dup2': objectMD([keys[1]], { versionId: 'v1', isNull: true }),
                    'null-dup2\0v1': objectMD([keys[1]], { versionId: 'v1', isNull: true }),
                    // not counted: no versioned key, or only of an older
                    // version that is not null
                    'null-only': objectMD([keys[2]], { versionId: 'v1', isNull: true }),
                    'null-and-older-version': objectMD([keys[3]], { versionId: 'v1', isNull: true }),
                    'null-and-older-version\0v2': objectMD([keys[4]], { versionId: 'v2' }),
                },
                { vFormat: 'v0' },
            );

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            // not an issue
            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                objectsWithMasterWithoutVersion: 0,
                objectsWithMasterNotLatest: 0,
            });
            expect(findLogs(logs, 'null versions stored both in master and versioned keys found')).toEqual([
                {
                    level: 'warn',
                    message: 'null versions stored both in master and versioned keys found',
                    data: { count: 2, hint: 'run with --verbose to log each of them' },
                },
            ]);
            expect(findLogs(logs, 'null version stored both in master and versioned key found')).toEqual([]);

            // each of them is logged in verbose mode
            const verboseScan = await runScan(['--buckets', bucket, '--verbose']);
            expect(
                findLogs(verboseScan.logs, 'null version stored both in master and versioned key found').map(
                    entry => entry.data,
                ),
            ).toEqual([
                { objectUrl: `s3://${bucket}/null-dup1`, versionedKeyUrl: `s3://${bucket}/null-dup1?versionId=v1` },
                { objectUrl: `s3://${bucket}/null-dup2`, versionedKeyUrl: `s3://${bucket}/null-dup2?versionId=v1` },
            ]);
            expect(
                findLogs(verboseScan.logs, 'null versions stored both in master and versioned keys found').map(
                    entry => entry.data,
                ),
            ).toEqual([{ count: 2 }]);
        });

        it('should only scan MPU objects with --mpu-only', async () => {
            const [key1, key2, key3] = newSproxydKeys(3);
            const bucket = await setupBucket({
                mpu: mpuObjectMD([key1, key2]),
                regular: objectMD([key3]),
            });

            const { status, exitCode } = await runScan(['--buckets', bucket, '--mpu-only']);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                objectsScanned: 1,
                objectsSkipped: 1,
            });
        });

        // with a limit of 1, each master key is listed alone; with a
        // limit of 2, master keys ending a listing page are listed
        // again in the next page, and must only be processed once
        it.each([1, 2])('should give the same results when listing %i key(s) at a time', async listingLimit => {
            const [key1, key2, key3, key4] = newSproxydKeys(4);
            const bucket = await setupBucket({
                'object1': objectMD([key1]),
                'object2': objectMD([key2]),
                // duplicate key of object1, found in a later listing page
                'object3': objectMD([key3, key1]),
                // the versioned key matching the master key may be
                // listed in the next page, and must still be skipped
                'versioned': objectMD([key4], { versionId: 'v1' }),
                'versioned\0v1': objectMD([key4], { versionId: 'v1' }),
            });

            const defaultScan = await runScan(['--buckets', bucket]);
            const pagedScan = await runScan(['--buckets', bucket, '--listing-limit', `${listingLimit}`]);

            expect(pagedScan.exitCode).toBe(102);
            expect(pagedScan.status).toMatchObject({
                objectsScanned: 4,
                objectsWithDupKeys: 1,
            });
            expect(pagedScan.exitCode).toBe(defaultScan.exitCode);
            expect(pagedScan.status).toEqual(defaultScan.status);
        });

        it('should fetch the locations of objects trimmed from the listing', async () => {
            // enough parts for bucketd to trim the "location" field
            // from the listing entry
            const bigObjectKeys = newSproxydKeys(200);
            const bigObjectMD = mpuObjectMD(bigObjectKeys);
            expect(JSON.stringify(bigObjectMD).length).toBeGreaterThanOrEqual(TRIM_METADATA_MIN_BLOB_SIZE);
            const bucket = await setupBucket({
                'big-mpu': bigObjectMD,
                // shares a key with the big MPU, only found if the
                // big MPU locations are fetched
                'small': objectMD([bigObjectKeys[100]]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(102);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithDupKeys: 1,
                objectsErrors: 0,
            });
            const dupLogs = findLogs(logs, 'duplicate sproxyd key found');
            expect(dupLogs).toHaveLength(1);
            expect(dupLogs[0].data.sproxydKey).toBe(bigObjectKeys[100]);
            expect([dupLogs[0].data.objectUrl, dupLogs[0].data.objectUrl2].sort()).toEqual([
                `s3://${bucket}/big-mpu`,
                `s3://${bucket}/small`,
            ]);
        });
    });

    describe('bucket selection', () => {
        it('should resume from --from-url', async () => {
            const objects = {
                a: objectMD(newSproxydKeys(1)),
                b: objectMD(newSproxydKeys(1)),
                c: objectMD(newSproxydKeys(1)),
            };
            const bucket1 = await setupBucket(objects);
            const bucket2 = await setupBucket(objects);
            const bucket3 = await setupBucket(objects);

            const { status, exitCode, logs } = await runScan([
                '--buckets',
                `${bucket1},${bucket2},${bucket3}`,
                '--from-url',
                `s3://${bucket2}/b`,
            ]);

            expect(exitCode).toBe(0);
            // "c" in bucket2, then all 3 objects of bucket3
            expect(status.objectsScanned).toBe(4);
            expect(getScannedBuckets(logs)).toEqual([bucket2, bucket3]);
        });

        it('should resume after all versions of the --from-url object', async () => {
            const [key1, key2, key3] = newSproxydKeys(3);
            const bucket = await setupBucket(
                {
                    'object1': objectMD([key1], { versionId: 'v1' }),
                    'object1\0v1': objectMD([key1], { versionId: 'v1' }),
                    'object1\0v2': objectMD([key2], { versionId: 'v2' }),
                    'object2': objectMD([key3], { versionId: 'v3' }),
                    'object2\0v3': objectMD([key3], { versionId: 'v3' }),
                },
                { vFormat: 'v0' },
            );

            const resumedScan = await runScan(['--buckets', bucket, '--from-url', `s3://${bucket}/object1`]);
            expect(resumedScan.exitCode).toBe(0);
            expect(resumedScan.status.objectsScanned).toBe(1);
        });

        it('should resume from a --from-url key with URL-encoded characters', async () => {
            const bucket = await setupBucket({
                'dir$1/a': objectMD(newSproxydKeys(1)),
                'dir$1/b': objectMD(newSproxydKeys(1)),
                'dir$1/c': objectMD(newSproxydKeys(1)),
            });

            const { status, exitCode } = await runScan([
                '--buckets',
                bucket,
                '--from-url',
                // as logged by the scan
                getObjectURL(bucket, 'dir$1/b'),
            ]);

            expect(exitCode).toBe(0);
            // "dir$1/c"
            expect(status.objectsScanned).toBe(1);
        });

        it('should skip buckets that do not exist', async () => {
            const missingBucket = uniqueBucketName('metadatascan-missing');
            const bucket = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });

            const { status, exitCode } = await runScan(['--buckets', `${missingBucket},${bucket}`]);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                bucketsDeleted: 1,
                objectsScanned: 1,
            });
        });

        it('should scan the buckets of --raft-sessions', async () => {
            const bucket1 = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });
            const bucket2 = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });
            // buckets may be placed on any raft session
            const raftSessions = new Set([await getBucketRaftSession(bucket1), await getBucketRaftSession(bucket2)]);

            const { logs } = await runScan(['--raft-sessions', [...raftSessions].join(',')]);

            // other buckets of the raft sessions, created by other
            // tests, may be scanned as well, so only check for the
            // test buckets
            const scannedBuckets = getScannedBuckets(logs);
            expect(scannedBuckets).toContain(bucket1);
            expect(scannedBuckets).toContain(bucket2);
        });
    });

    describe('missing sproxyd keys check', () => {
        it('should detect missing sproxyd keys', async () => {
            const [key1, key2, missingKey] = newSproxydKeys(3);
            fakeSproxyd.missingKeys.add(missingKey);
            const bucket = await setupBucket({
                object1: objectMD([key1]),
                object2: objectMD([key2, missingKey]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithMissingKeys: 1,
                objectsErrors: 0,
            });
            const missingLogs = findLogs(logs, 'sproxyd check reported missing key');
            expect(missingLogs).toHaveLength(1);
            expect(missingLogs[0].data).toMatchObject({
                objectUrl: `s3://${bucket}/object2`,
                sproxydKey: missingKey,
            });
        });

        it.each([
            [404, 101, 'objectsWithMissingKeys', 'sproxyd check reported missing key'],
            [422, 106, 'objectsWithUnreadableKeys', 'sproxyd check reported unreadable key'],
        ])(
            'should only report keys failing with %i if still referenced',
            async (httpCode, issueExitCode, counter, message) => {
                const [oldKey, ...keys] = newSproxydKeys(7);
                const newMD = objectMD([oldKey], { versionId: 'v0' });
                const v1 = i => objectMD([keys[i]], { versionId: 'v1' });
                const nullV1 = i => objectMD([keys[i]], { versionId: 'v1', isNull: true });
                const bucket = await setupBucket(
                    {
                        'deleted': objectMD([keys[0]]),
                        'malformed': objectMD([keys[1]]),
                        'null-with-newer-version': nullV1(2),
                        'overwritten': objectMD([keys[3]]),
                        'unchanged': objectMD([keys[4]]),
                        'with-newer-version': v1(5),
                        'with-newer-version\0v1': v1(5),
                    },
                    { vFormat: 'v0' },
                );
                // updates of each object, done when its key is checked
                const updates = [
                    () => deleteObjectMD(bucket, 'deleted'),
                    () => putObjectMD(bucket, 'malformed', '{"content-length":'),
                    async () => {
                        await putObjectMD(bucket, 'null-with-newer-version\0', nullV1(2));
                        await putObjectMD(bucket, 'null-with-newer-version\0v0', newMD);
                        await putObjectMD(bucket, 'null-with-newer-version', newMD);
                    },
                    () => putObjectMD(bucket, 'overwritten', objectMD([oldKey])),
                    () => {},
                    async () => {
                        await putObjectMD(bucket, 'with-newer-version\0v0', newMD);
                        await putObjectMD(bucket, 'with-newer-version', newMD);
                    },
                ];
                fakeSproxyd.holdRequests(async (req, res) => {
                    await updates[keys.indexOf(req.url.split('/').pop())]();
                    res.writeHead(httpCode).end();
                });

                const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

                expect(exitCode).toBe(issueExitCode);
                expect(status).toMatchObject({ objectsScanned: 6, [counter]: 3, objectsErrors: 1 });
                expect(
                    findLogs(logs, message)
                        .map(entry => entry.data.objectUrl)
                        .sort(),
                ).toEqual([
                    `s3://${bucket}/null-with-newer-version`,
                    `s3://${bucket}/unchanged`,
                    `s3://${bucket}/with-newer-version`,
                ]);
                expect(
                    findLogs(logs, 'error rechecking object with missing or unreadable sproxyd keys').map(
                        entry => entry.data,
                    ),
                ).toMatchObject([{ objectUrl: `s3://${bucket}/malformed`, sproxydKeys: [keys[1]] }]);
            },
        );

        it('should check sproxyd keys of locations stored as bare strings', async () => {
            const [key1, missingKey, dupKey] = newSproxydKeys(3);
            fakeSproxyd.missingKeys.add(missingKey);
            const bucket = await setupBucket({
                object1: objectMD([key1, missingKey], { location: [key1, missingKey] }),
                object2: objectMD([dupKey]),
                object3: objectMD([dupKey], { location: [dupKey] }),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsScanned: 3,
                objectsWithMissingKeys: 1,
                objectsWithDupKeys: 1,
                objectsErrors: 0,
            });
            const missingLogs = findLogs(logs, 'sproxyd check reported missing key');
            expect(missingLogs).toHaveLength(1);
            expect(missingLogs[0].data).toMatchObject({
                objectUrl: `s3://${bucket}/object1`,
                sproxydKey: missingKey,
            });
            const dupLogs = findLogs(logs, 'duplicate sproxyd key found');
            expect(dupLogs).toHaveLength(1);
            expect(dupLogs[0].data).toMatchObject({ sproxydKey: dupKey });
        });

        it('should not check keys of locations not of the "scality" type without a location configuration', async () => {
            const [key1] = newSproxydKeys(1);
            const cloudLocation = {
                key: 'cloud-key',
                size: 1,
                start: 0,
                dataStoreName: 'aws-location',
                dataStoreType: 'aws_s3',
            };
            const bucket = await setupBucket({
                object1: objectMD([key1, 'cloud-key'], { location: [...locations([key1]), cloudLocation] }),
                // same key, not reported as a duplicate
                object2: objectMD(['cloud-key'], { location: [cloudLocation] }),
            });

            const { status, exitCode } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithKeysNotOnSproxyd: 2,
                objectsWithDupKeys: 0,
                objectsWithMissingKeys: 0,
            });
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD '))).toEqual([
                `HEAD /${fakeSproxyd.alias}/${key1}`,
            ]);
        });

        it.each([
            ['with', ['--check-missing-sproxyd-keys']],
            ['without', []],
        ])('should report locations without "dataStoreName" as broken metadata, %s key checks', async (_, options) => {
            const [key1, key2] = newSproxydKeys(2);
            const bucket = await setupBucket({
                object: objectMD([key1, key2], {
                    location: [...locations([key1]), { key: key2, size: 1, start: 1 }],
                }),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, ...options]);

            expect(exitCode).toBe(105);
            expect(status).toMatchObject({ objectsScanned: 1, objectsWithBrokenMetadata: 1 });
            expect(status.keysPerLocation).toEqual({ 'us-east-1': 1 });
            expect(findLogs(logs, 'location without "dataStoreName"').map(entry => entry.data)).toEqual([
                { objectUrl: `s3://${bucket}/object`, key: key2 },
            ]);
            // valid keys of the object are still checked
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD '))).toEqual(
                options.length > 0 ? [`HEAD /${fakeSproxyd.alias}/${key1}`] : [],
            );
        });

        it('should report keys of sproxyd locations not in the sproxyd key format as broken metadata', async () => {
            const [key1, key2, key3] = newSproxydKeys(3);
            const lowerCaseKey = key3.toLowerCase();
            const bucket = await setupBucket({
                object1: objectMD([key1, 'invalid-key'], {
                    location: [
                        { ...locations([key1])[0], dataStoreType: 'scality' },
                        // without "dataStoreType", stored on sproxyd
                        { key: 'invalid-key', size: 1, start: 1, dataStoreName: 'us-east-1' },
                    ],
                }),
                object2: objectMD([key2]),
                object3: objectMD([lowerCaseKey], {
                    location: [{ ...locations([lowerCaseKey])[0], dataStoreType: 'scality' }],
                }),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(105);
            expect(status).toMatchObject({
                objectsScanned: 3,
                objectsWithBrokenMetadata: 2,
                objectsWithKeysNotOnSproxyd: 0,
                objectsWithMissingKeys: 0,
            });
            // valid keys of the object are still checked
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD ')).sort()).toEqual(
                [key1, key2].map(key => `HEAD /${fakeSproxyd.alias}/${key}`).sort(),
            );
            expect(findLogs(logs, 'invalid sproxyd key').map(entry => entry.data)).toEqual([
                {
                    objectUrl: `s3://${bucket}/object1`,
                    key: 'invalid-key',
                    dataStoreName: 'us-east-1',
                    dataStoreType: undefined,
                },
                {
                    objectUrl: `s3://${bucket}/object3`,
                    key: lowerCaseKey,
                    dataStoreName: 'us-east-1',
                    dataStoreType: 'scality',
                },
            ]);
        });

        it('should count sproxyd errors', async () => {
            const [key1, failingKey] = newSproxydKeys(2);
            fakeSproxyd.failingKeys.add(failingKey);
            const bucket = await setupBucket({
                object1: objectMD([key1]),
                object2: objectMD([failingKey]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(103);
            expect(status).toMatchObject({
                objectsScanned: 2,
                objectsWithMissingKeys: 0,
                objectsErrors: 1,
            });
            const errorLogs = findLogs(logs, 'sproxyd check returned HTTP error');
            expect(errorLogs).toHaveLength(1);
            expect(errorLogs[0].data).toMatchObject({
                objectUrl: `s3://${bucket}/object2`,
                sproxydKey: failingKey,
                httpCode: 500,
                ringStatus: 'SCAL_RING_ERROR',
            });
        });

        it('should detect unreadable sproxyd keys apart from errors', async () => {
            const [key1, key2, unreadableKey1, unreadableKey2] = newSproxydKeys(4);
            fakeSproxyd.unreadableKeys.add(unreadableKey1);
            fakeSproxyd.unreadableKeys.add(unreadableKey2);
            const bucket = await setupBucket({
                object1: objectMD([key1]),
                object2: objectMD([key2, unreadableKey1]),
                object3: objectMD([unreadableKey2]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(106);
            expect(status).toMatchObject({
                objectsScanned: 3,
                objectsWithMissingKeys: 0,
                objectsWithUnreadableKeys: 2,
                objectsErrors: 0,
            });
            const unreadableLogs = findLogs(logs, 'sproxyd check reported unreadable key');
            expect(unreadableLogs).toHaveLength(2);
            expect(unreadableLogs.map(entry => entry.data.sproxydKey).sort()).toEqual(
                [unreadableKey1, unreadableKey2].sort(),
            );
            for (const entry of unreadableLogs) {
                expect(entry.data).toMatchObject({
                    httpCode: 422,
                    ringStatus: 'SCAL_RING_ECORRUPT',
                });
            }
            expect(findLogs(logs, 'sproxyd check returned HTTP error')).toHaveLength(0);
            const summary = findLogs(logs, 'completed scan');
            expect(summary).toHaveLength(1);
            expect(summary[0].data.issues).toEqual({ objects: { unreadableKeys: 2 } });
        });

        it('should count an object both with missing keys and with unreadable keys', async () => {
            const [missingKey, unreadableKey] = newSproxydKeys(2);
            fakeSproxyd.missingKeys.add(missingKey);
            fakeSproxyd.unreadableKeys.add(unreadableKey);
            const bucket = await setupBucket({
                object: mpuObjectMD([missingKey, unreadableKey]),
            });

            const { status, exitCode } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            // missing keys take precedence in the exit code
            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsScanned: 1,
                objectsWithMissingKeys: 1,
                objectsWithUnreadableKeys: 1,
                objectsErrors: 0,
            });
        });

        it('should count an object both with missing keys and with errors', async () => {
            const [key1, missingKey, failingKey] = newSproxydKeys(3);
            fakeSproxyd.missingKeys.add(missingKey);
            fakeSproxyd.failingKeys.add(failingKey);
            const bucket = await setupBucket({
                object: objectMD([key1, missingKey, failingKey]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            // missing keys take precedence in the exit code
            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsScanned: 1,
                objectsWithMissingKeys: 1,
                objectsErrors: 1,
            });
            expect(findLogs(logs, 'sproxyd check reported missing key')).toHaveLength(1);
            expect(findLogs(logs, 'sproxyd check returned HTTP error')).toHaveLength(1);
        });

        it('should check the fetched locations of objects trimmed from the listing', async () => {
            const bigObjectKeys = newSproxydKeys(200);
            fakeSproxyd.missingKeys.add(bigObjectKeys[123]);
            const bucket = await setupBucket({
                'big-mpu': mpuObjectMD(bigObjectKeys),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsScanned: 1,
                objectsWithMissingKeys: 1,
            });
            const missingLogs = findLogs(logs, 'sproxyd check reported missing key');
            expect(missingLogs).toHaveLength(1);
            expect(missingLogs[0].data).toMatchObject({
                objectUrl: `s3://${bucket}/big-mpu`,
                sproxydKey: bigObjectKeys[123],
            });
        });

        it('should ignore objects trimmed from the listing and deleted before their metadata is fetched', async () => {
            const bucket = await setupBucket({
                'big-mpu': mpuObjectMD(newSproxydKeys(200)),
                // checked before the big MPU with a single worker
                'a-small': objectMD(newSproxydKeys(1)),
            });
            fakeSproxyd.holdRequests(async (req, res) => {
                await deleteObjectMD(bucket, 'big-mpu');
                res.writeHead(200).end();
            });

            const { status, exitCode, logs } = await runScan([
                '--buckets',
                bucket,
                '--check-missing-sproxyd-keys',
                '--workers',
                '1',
                '--verbose',
            ]);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({ objectsScanned: 1, objectsErrors: 0 });
            expect(findLogs(logs, 'object deleted since it was listed').map(entry => entry.data)).toMatchObject([
                { objectUrl: `s3://${bucket}/big-mpu` },
            ]);
        });

        it('should fail when the sproxyd configuration cannot be fetched', async () => {
            fakeSproxyd.confStatus = 500;
            const bucket = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });

            await expect(runScan(['--buckets', bucket, '--check-missing-sproxyd-keys'])).rejects.toThrow(
                /\/\.conf returned status 500/,
            );
        });

        describe('with several locations', () => {
            let configDir;

            function scalityLocation(alias) {
                return {
                    type: 'scality',
                    details: {
                        connector: { sproxyd: { bootstrapList: ['127.0.0.1:8181'], path: `/proxy/${alias}/` } },
                    },
                };
            }

            /**
             * Write a location configuration as generated by Federation,
             * with the "legacy" location under the "sproxyd" key and an
             * alias location
             *
             * @param {object} [extraLocations] - locations to add
             * @return {string} - path of the location configuration file
             */
            function writeLocationConfig(extraLocations = {}) {
                const file = path.join(configDir, 'locationConfig.json');
                fs.writeFileSync(
                    file,
                    JSON.stringify({
                        'sproxyd': scalityLocation('dc-1'),
                        'dc-1': scalityLocation('dc-1'),
                        'us-east-1': scalityLocation('dc-1'),
                        'dc-2': scalityLocation('dc-2'),
                        'aws-location': { type: 'aws_s3', details: { bucketName: 'target' } },
                        ...extraLocations,
                    }),
                );
                return file;
            }

            function locationsOn(dataStoreName, keys) {
                return keys.map((key, i) => ({ key, size: 1, start: i, dataStoreName }));
            }

            beforeAll(() => {
                configDir = fs.mkdtempSync(path.join(os.tmpdir(), 'metadatascan-'));
            });

            afterAll(() => {
                fs.rmSync(configDir, { recursive: true, force: true });
            });

            beforeEach(() => {
                fakeSproxyd.aliases = ['dc-1', 'dc-2'];
            });

            it('should check each sproxyd key on the ring driver of its location', async () => {
                const [key1, missingKey, key3, key4] = newSproxydKeys(4);
                fakeSproxyd.missingKeys.add(missingKey);
                const bucket = await setupBucket({
                    'object1': objectMD([key1, missingKey], {
                        location: [...locationsOn('us-east-1', [key1]), ...locationsOn('dc-2', [missingKey])],
                    }),
                    // legacy location, stored as a bare key string
                    'object2': objectMD([key3], { location: [key3] }),
                    // without "dataStoreName", so broken metadata
                    'object3': objectMD([key4], { location: [{ key: key4, size: 1, start: 0 }] }),
                    'cloud-object': objectMD(['cloud-object'], {
                        location: locationsOn('aws-location', ['cloud-object']),
                    }),
                });

                const { status, exitCode, logs } = await runScan([
                    '--buckets',
                    bucket,
                    '--check-missing-sproxyd-keys',
                    '--location-config-file',
                    writeLocationConfig(),
                ]);

                expect(exitCode).toBe(101);
                expect(status).toMatchObject({
                    objectsScanned: 4,
                    objectsWithKeysNotOnSproxyd: 1,
                    objectsWithMissingKeys: 1,
                    objectsWithBrokenMetadata: 1,
                    objectsWithUnresolvedLocations: 0,
                    objectsErrors: 0,
                });
                // the key of object3 is not counted
                expect(status.keysPerLocation).toEqual({
                    'us-east-1': 1,
                    'dc-2': 1,
                    'sproxyd': 1,
                    'aws-location': 1,
                });
                expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD ')).sort()).toEqual(
                    [`/dc-1/${key1}`, `/dc-2/${missingKey}`, `/dc-1/${key3}`].map(url => `HEAD ${url}`).sort(),
                );
                const missingLogs = findLogs(logs, 'sproxyd check reported missing key');
                expect(missingLogs).toHaveLength(1);
                expect(missingLogs[0].data).toEqual({
                    objectUrl: `s3://${bucket}/object1`,
                    sproxydKey: missingKey,
                    dataStoreName: 'dc-2',
                    sproxydAlias: 'dc-2',
                });
            });

            it('should not report duplicates of keys not stored on sproxyd, without checking keys', async () => {
                const [key1] = newSproxydKeys(1);
                // cloud locations may have the same key for several
                // objects, e.g. the object key for all its versions
                const bucket = await setupBucket({
                    object1: objectMD([key1, 'cloud-key'], {
                        location: [...locationsOn('dc-1', [key1]), ...locationsOn('aws-location', ['cloud-key'])],
                    }),
                    object2: objectMD(['cloud-key'], { location: locationsOn('aws-location', ['cloud-key']) }),
                });

                const { status, exitCode } = await runScan([
                    '--buckets',
                    bucket,
                    '--location-config-file',
                    writeLocationConfig(),
                ]);

                expect(exitCode).toBe(0);
                expect(status).toMatchObject({
                    objectsScanned: 2,
                    objectsWithKeysNotOnSproxyd: 2,
                    objectsWithDupKeys: 0,
                });
                // sproxyd is not queried without checking keys
                expect(fakeSproxyd.requests).toEqual([]);
            });

            it('should count objects with locations not in the location configuration', async () => {
                const [key1, key2] = newSproxydKeys(2);
                const bucket = await setupBucket({
                    object: objectMD([key1, key2], {
                        location: [...locationsOn('dc-1', [key1]), ...locationsOn('unknown', [key2])],
                    }),
                });

                const { status, exitCode, logs } = await runScan([
                    '--buckets',
                    bucket,
                    '--check-missing-sproxyd-keys',
                    '--location-config-file',
                    writeLocationConfig(),
                ]);

                expect(exitCode).toBe(117);
                expect(status).toMatchObject({
                    objectsScanned: 1,
                    objectsWithMissingKeys: 0,
                    objectsWithUnresolvedLocations: 1,
                });
                expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD '))).toEqual([`HEAD /dc-1/${key1}`]);
                expect(findLogs(logs, 'location of sproxyd key not in the location configuration')).toEqual([
                    {
                        level: 'error',
                        message: 'location of sproxyd key not in the location configuration',
                        data: { objectUrl: `s3://${bucket}/object`, sproxydKey: key2, dataStoreName: 'unknown' },
                    },
                ]);
            });

            it('should count objects with a location type not matching the location configuration', async () => {
                const [key1, key2] = newSproxydKeys(2);
                const bucket = await setupBucket({
                    // checked as stored on sproxyd, as configured
                    object1: objectMD([key1], {
                        location: [{ ...locationsOn('dc-1', [key1])[0], dataStoreType: 'aws_s3' }],
                    }),
                    // not checked as not stored on sproxyd, as configured
                    object2: objectMD(['cloud-key'], {
                        location: [{ ...locationsOn('aws-location', ['cloud-key'])[0], dataStoreType: 'scality' }],
                    }),
                    object3: objectMD([key2], {
                        location: [{ ...locationsOn('dc-2', [key2])[0], dataStoreType: 'scality' }],
                    }),
                });

                const { status, exitCode, logs } = await runScan([
                    '--buckets',
                    bucket,
                    '--check-missing-sproxyd-keys',
                    '--location-config-file',
                    writeLocationConfig(),
                ]);

                expect(exitCode).toBe(118);
                expect(status).toMatchObject({
                    objectsScanned: 3,
                    objectsWithKeysNotOnSproxyd: 1,
                    objectsWithLocationTypeMismatch: 2,
                    objectsWithBrokenMetadata: 0,
                });
                expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD ')).sort()).toEqual(
                    [`/dc-1/${key1}`, `/dc-2/${key2}`].map(url => `HEAD ${url}`).sort(),
                );
                expect(
                    findLogs(logs, 'location type not matching the location configuration').map(entry => entry.data),
                ).toEqual([
                    {
                        objectUrl: `s3://${bucket}/object1`,
                        key: key1,
                        dataStoreName: 'dc-1',
                        dataStoreType: 'aws_s3',
                        configuredDataStoreType: 'scality',
                    },
                    {
                        objectUrl: `s3://${bucket}/object2`,
                        key: 'cloud-key',
                        dataStoreName: 'aws-location',
                        dataStoreType: 'scality',
                        configuredDataStoreType: 'aws_s3',
                    },
                ]);
            });

            it('should fail without a location configuration', async () => {
                const bucket = await setupBucket({ object: objectMD(newSproxydKeys(1)) });

                await expect(runScan(['--buckets', bucket, '--check-missing-sproxyd-keys'])).rejects.toThrow(
                    'sproxyd declares several ring drivers (dc-1, dc-2)',
                );
            });

            it('should fail when a location does not match any ring driver', async () => {
                const bucket = await setupBucket({ object: objectMD(newSproxydKeys(1)) });
                const locationConfigFile = writeLocationConfig({ 'dc-3': scalityLocation('dc-3') });

                await expect(
                    runScan([
                        '--buckets',
                        bucket,
                        '--check-missing-sproxyd-keys',
                        '--location-config-file',
                        locationConfigFile,
                    ]),
                ).rejects.toThrow('location "dc-3" has the sproxyd path "/proxy/dc-3/"');
            });

            it.each([
                {
                    desc: 'does not exist',
                    fileName: 'nonexistent.json',
                    expectedError: 'nonexistent.json is missing or is not valid JSON',
                },
                {
                    desc: 'is a directory',
                    fileName: '.',
                    expectedError: 'EISDIR',
                },
            ])('should fail when the location configuration file $desc', async ({ fileName, expectedError }) => {
                const { logger, entries } = createCaptureLogger();
                const locationConfigFile = path.join(configDir, fileName);

                await expect(
                    runScan(['--buckets', 'bucket', '--location-config-file', locationConfigFile], { logger }),
                ).rejects.toThrow(expectedError);
                expect(findLogs(entries, 'an error occurred during scan')).toHaveLength(1);
            });
        });
    });

    describe('MPU shadow buckets', () => {
        const UPLOAD_ID = '0123456789abcdef0123456789abcdef';

        function partKey(partNumber) {
            return `${UPLOAD_ID}..|..${String(partNumber).padStart(5, '0')}`;
        }

        function partMD(sproxydKeys, extra = {}) {
            return {
                'md-model-version': 3,
                'partLocations': locations(sproxydKeys),
                'content-md5': '0123456789abcdef0123456789abcdef',
                'content-length': sproxydKeys.length,
                ...extra,
            };
        }

        /**
         * Create an MPU shadow bucket, deleted after the test
         *
         * @param {object} entries - see createBucketWithObjects()
         * @param {object} [options] - see createBucket()
         * @return {Promise<string>} - bucket name
         */
        async function setupShadowBucket(entries, options) {
            const bucket = `mpuShadowBucket${uniqueBucketName('metadatascan')}`;
            createdBuckets.push(bucket);
            await createBucketWithObjects(bucket, entries, options);
            return bucket;
        }

        it.each(['v0', 'v1'])('should scan a %s shadow bucket without issue', async vFormat => {
            const [key1, key2, key3, sharedKey] = newSproxydKeys(4);
            const bucket = await setupShadowBucket(
                {
                    [`overview..|..object..|..${UPLOAD_ID}`]: { id: UPLOAD_ID },
                    [partKey(1)]: partMD([key1]),
                    // copy of a part of an object with several locations
                    [partKey(2)]: partMD([key2, sharedKey]),
                    // copy of an empty object
                    [partKey(3)]: partMD([]),
                    // format before md-model-version 3
                    [partKey(4)]: partMD([key3], { partLocations: locations([key3])[0] }),
                    // duplicate keys of parts are not checked
                    [partKey(5)]: partMD([sharedKey]),
                    // key of a cloud location, not checked
                    [partKey(6)]: partMD(['cloud-key'], {
                        partLocations: [{ key: 'cloud-key', dataStoreName: 'aws-location', dataStoreType: 'aws_s3' }],
                    }),
                    // not an MPU part stored on sproxyd
                    'externalUploadId..|..00001': { 'content-length': 1 },
                },
                { vFormat },
            );

            // MPU parts are still scanned with --mpu-only
            const { status, exitCode, logs } = await runScan([
                '--buckets',
                bucket,
                '--check-missing-sproxyd-keys',
                '--mpu-only',
            ]);

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                objectsScanned: 0,
                objectsSkipped: 0,
                keysPerLocation: {},
                internalEntriesScanned: 2,
                mpuPartsScanned: 6,
                mpuPartsWithKeysNotOnSproxyd: 1,
                mpuPartsKeysPerLocation: { 'us-east-1': 5, 'aws-location': 1 },
            });
            expect(findLogs(logs, 'completed scan')[0].data).toMatchObject({
                withKeysNotOnSproxyd: { objects: 0, mpuParts: 1 },
                keysPerLocation: { objects: {}, mpuParts: { 'us-east-1': 5, 'aws-location': 1 } },
            });
            expect(logs.filter(({ level }) => level === 'error' || level === 'warn')).toEqual([]);
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD')).sort()).toEqual(
                [key1, key2, sharedKey, key3, sharedKey].map(key => `HEAD /${fakeSproxyd.alias}/${key}`).sort(),
            );
        });

        it('should detect issues of sproxyd keys of MPU parts', async () => {
            const [missingKey, unreadableKey, failingKey] = newSproxydKeys(3);
            fakeSproxyd.missingKeys.add(missingKey);
            fakeSproxyd.unreadableKeys.add(unreadableKey);
            fakeSproxyd.failingKeys.add(failingKey);
            const bucket = await setupShadowBucket({
                [partKey(1)]: partMD([missingKey]),
                [partKey(2)]: partMD([unreadableKey]),
                [partKey(3)]: partMD([failingKey]),
            });

            const { status, exitCode, logs } = await runScan(['--buckets', bucket, '--check-missing-sproxyd-keys']);

            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsWithMissingKeys: 0,
                objectsWithUnreadableKeys: 0,
                objectsErrors: 0,
                mpuPartsScanned: 3,
                mpuPartsWithMissingKeys: 1,
                mpuPartsWithUnreadableKeys: 1,
                mpuPartsErrors: 1,
            });
            expect(findLogs(logs, 'sproxyd check reported missing key')[0].data).toMatchObject({
                objectUrl: `s3://${bucket}/${encodeURIComponent(partKey(1))}`,
                sproxydKey: missingKey,
            });
            expect(findLogs(logs, 'completed scan')[0].data).toMatchObject({
                scanned: { objects: 0, internalEntries: 0, mpuParts: 3 },
                checkMissingSproxydKeys: true,
                issues: {
                    mpuParts: { missingKeys: 1, unreadableKeys: 1, errors: 1 },
                },
            });
        });

        it('should detect MPU parts with broken metadata without checking sproxyd keys', async () => {
            const bucket = await setupShadowBucket({
                [partKey(1)]: partMD(newSproxydKeys(1), { partLocations: undefined }),
                [partKey(2)]: partMD(newSproxydKeys(1), { 'content-length': undefined }),
                [partKey(3)]: partMD(['not-a-sproxyd-key']),
                [partKey(4)]: partMD(newSproxydKeys(1)),
            });

            const { status, exitCode } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(105);
            expect(status).toMatchObject({
                objectsWithBrokenMetadata: 0,
                mpuPartsScanned: 4,
                mpuPartsWithBrokenMetadata: 3,
            });
            expect(status).not.toHaveProperty('mpuPartsWithMissingKeys');
            expect(fakeSproxyd.requests).toEqual([]);
        });

        it('should detect entries with invalid metadata', async () => {
            const overviewKey = `overview..|..object..|..${UPLOAD_ID}`;
            const bucket = await setupShadowBucket({
                [overviewKey]: '{"id":"trunc',
                [partKey(1)]: '{"id":}',
                [partKey(2)]: '{}',
                [partKey(3)]: `${JSON.stringify(partMD(newSproxydKeys(1)))}\n`,
            });

            const { status, exitCode } = await runScan(['--buckets', bucket]);

            expect(exitCode).toBe(108);
            expect(status).toMatchObject({
                objectsScanned: 0,
                objectsWithTruncatedMetadata: 0,
                objectsWithMalformedMetadata: 0,
                objectsWithEmptyMetadata: 0,
                objectsWithTrailingWhitespace: 0,
                internalEntriesScanned: 1,
                internalEntriesWithTruncatedMetadata: 1,
                mpuPartsScanned: 3,
                mpuPartsWithMalformedMetadata: 1,
                mpuPartsWithEmptyMetadata: 1,
                mpuPartsWithTrailingWhitespace: 1,
            });
        });

        it('should scan the shadow buckets of --raft-sessions', async () => {
            const bucket = await setupShadowBucket({ [partKey(1)]: partMD(newSproxydKeys(1)) });

            const { logs } = await runScan(['--raft-sessions', await getBucketRaftSession(bucket)]);

            expect(getScannedBuckets(logs)).toContain(bucket);
        });

        it('should scan the entries given with --keys-from-stdin', async () => {
            const [missingKey] = newSproxydKeys(1);
            fakeSproxyd.missingKeys.add(missingKey);
            const bucket = await setupShadowBucket({ [partKey(1)]: partMD([missingKey]) });
            const stdin = Readable.from([1, 2].map(n => `${JSON.stringify({ bucket, key: partKey(n) })}\n`));

            const { status, exitCode } = await runScan(['--keys-from-stdin', '--check-missing-sproxyd-keys'], {
                stdin,
            });

            expect(exitCode).toBe(101);
            expect(status).toMatchObject({
                objectsScanned: 0,
                objectsErrors: 0,
                internalEntriesScanned: 0,
                mpuPartsScanned: 2,
                mpuPartsErrors: 1,
                mpuPartsWithMissingKeys: 1,
            });
        });
    });

    describe('listing digests', () => {
        let tmpDir;
        let digestsDir;

        beforeEach(() => {
            tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'metadataScan-digests-'));
            digestsDir = path.join(tmpDir, 'digests');
        });

        afterEach(() => {
            fs.rmSync(tmpDir, { recursive: true, force: true });
        });

        /**
         * Compute the digest of a block of entries, independently
         * from BlockDigestsStream: the hash of the concatenation of,
         * for each entry, the MD5 hash of its key followed by its value
         *
         * @param {object[]} entries - block entries, as { key, value }
         * @return {object} - { size, digest } as stored in the digests
         * database
         */
        function blockDigest(entries) {
            const hash = crypto.createHash('md5');
            for (const { key, value } of entries) {
                hash.update(crypto.createHash('md5').update(key).digest());
                hash.update(value);
            }
            return { size: entries.length, digest: hash.digest('hex') };
        }

        /**
         * Expected contents of the digests database: blocks of
         * blockSize entries, restarting at each bucket, keyed by
         * their last key
         *
         * @param {object[][]} bucketsEntries - for each bucket, the
         * entries expected in the digests, as { key, value }
         * @param {number} blockSize - number of entries in each block
         * @return {object[]} - expected { key, value } database
         * entries, sorted by key
         */
        function expectedDigests(bucketsEntries, blockSize) {
            const digests = [];
            for (const entries of bucketsEntries) {
                for (let i = 0; i < entries.length; i += blockSize) {
                    const block = entries.slice(i, i + blockSize);
                    digests.push({
                        key: block[block.length - 1].key,
                        value: blockDigest(block),
                    });
                }
            }
            return digests.sort((a, b) => (a.key < b.key ? -1 : 1));
        }

        async function readDigestsDb() {
            const db = new ClassicLevel(digestsDir, { createIfMissing: false });
            try {
                const entries = await db.iterator().all();
                return entries.map(([key, value]) => ({ key, value: JSON.parse(value) }));
            } finally {
                await db.close();
            }
        }

        it('should output the block digests of the scanned listings', async () => {
            const [key1, key2, key3, key4] = newSproxydKeys(4);
            const bigObjectKeys = newSproxydKeys(200);
            // metadata are stored as raw JSON strings, so that the
            // expected digested values are exactly what is stored
            const md = {
                regular: JSON.stringify(objectMD([key1])),
                empty: JSON.stringify(objectMD([], { 'content-length': 0, 'location': null })),
                phd: JSON.stringify(objectMD([key2], { isPHD: true })),
                versionedMaster: JSON.stringify(objectMD([key3], { versionId: 'v2' })),
                versionedV1: JSON.stringify(objectMD([key4], { versionId: 'v1' })),
                bigMpu: JSON.stringify(mpuObjectMD(bigObjectKeys)),
                other: JSON.stringify(objectMD(newSproxydKeys(1))),
            };
            expect(md.bigMpu.length).toBeGreaterThanOrEqual(TRIM_METADATA_MIN_BLOB_SIZE);
            const bucket1 = await setupBucket({
                'a-regular': md.regular,
                'b-empty': md.empty,
                'c-phd': md.phd,
                'd-empty-md': '{}',
                'e-versioned': md.versionedMaster,
                'e-versioned\0v1': md.versionedV1,
                'e-versioned\0v2': md.versionedMaster,
                'f-big-mpu': md.bigMpu,
            });
            const bucket2 = await setupBucket({
                object: md.other,
            });

            // entries of internal buckets are not included
            const shadowBucket = `mpuShadowBucket${bucket1}`;
            createdBuckets.push(shadowBucket);
            await createBucketWithObjects(shadowBucket, { overview: { id: 'uploadId' } });

            const { exitCode } = await runScan([
                '--buckets',
                `${bucket1},${shadowBucket},${bucket2}`,
                '--listing-digests-output-dir',
                digestsDir,
                '--listing-digests-block-size',
                '2',
            ]);

            // exit code from the object with empty metadata
            expect(exitCode).toBe(104);
            const bucket1Entries = [
                { key: `${bucket1}/a-regular`, value: md.regular },
                // empty objects are included
                { key: `${bucket1}/b-empty`, value: md.empty },
                // PHD objects and objects with empty metadata are not
                // included, and the master key is included under its
                // versioned key, which is then not included again
                { key: `${bucket1}/e-versioned\0v2`, value: md.versionedMaster },
                { key: `${bucket1}/e-versioned\0v1`, value: md.versionedV1 },
                // trimmed locations are restored for the digest to
                // match the stored metadata
                { key: `${bucket1}/f-big-mpu`, value: md.bigMpu },
            ];
            const bucket2Entries = [{ key: `${bucket2}/object`, value: md.other }];
            const digests = await readDigestsDb();
            // the last block of each bucket is flushed at the end of
            // the bucket: 2 + 2 + 1 entries for bucket1, 1 for bucket2
            expect(digests.map(({ value }) => value.size).sort()).toEqual([1, 1, 2, 2]);
            expect(digests).toEqual(expectedDigests([bucket1Entries, bucket2Entries], 2));
        });

        it('should fail when the digests database cannot be opened', async () => {
            const bucket = await setupBucket({
                object: objectMD(newSproxydKeys(1)),
            });
            // hold the database lock, so that the scan cannot open it
            const lockingDb = new ClassicLevel(digestsDir);
            await lockingDb.open();
            try {
                const startTime = Date.now();
                await expect(
                    runScan(['--buckets', bucket, '--listing-digests-output-dir', digestsDir]),
                ).rejects.toMatchObject({ code: 'LEVEL_DATABASE_NOT_OPEN' });
                // the listing is not retried on a digests error, which
                // would take at least 5 seconds per retry
                expect(Date.now() - startTime).toBeLessThan(5000);
            } finally {
                await lockingDb.close();
            }
        });
    });

    describe('--keys-from-stdin', () => {
        it.each(['v0', 'v1'])('should scan the objects given as input from a %s bucket', async vFormat => {
            const [key1, key2, key3] = newSproxydKeys(3);
            const bucket = await setupBucket({ object: objectMD([key1]) }, { vFormat });
            const versionPrefix = vFormat === 'v1' ? '\x7fV' : '';
            await putRawEntries(bucket, {
                [`${versionPrefix}versioned\0v1`]: objectMD([key2], { versionId: 'v1' }),
                [`${versionPrefix}versioned\0`]: objectMD([key3], { versionId: 'v2', isNull: true, isNull2: true }),
            });
            const stdin = Readable.from(
                [
                    { bucket, key: 'object' },
                    { bucket, key: 'versioned\0v1' },
                    { bucket, key: 'versioned\0' },
                    { bucket, key: 'does-not-exist' },
                    { key: 'object' },
                ].map(item => `${JSON.stringify(item)}\n`),
            );

            const { status, exitCode, logs } = await runScan(['--keys-from-stdin'], { stdin });

            expect(exitCode).toBe(103);
            expect(status).toMatchObject({
                // object, versioned\0v1, versioned\0 and does-not-exist
                objectsScanned: 4,
                objectsErrors: 1,
            });
            const fetchErrorLogs = findLogs(logs, 'error fetching object metadata');
            expect(fetchErrorLogs).toHaveLength(1);
            expect(fetchErrorLogs[0].data.objectUrl).toBe(`s3://${bucket}/does-not-exist`);
            expect(findLogs(logs, 'missing "bucket" attribute in JSON stream item')).toHaveLength(1);
        });

        it('should not check the locations of PHDs and non-MPU objects with --mpu-only', async () => {
            const [key1, key2] = newSproxydKeys(2);
            const bucket = await setupBucket({
                phd: { isPHD: true },
                regular: objectMD([key1]),
                mpu: mpuObjectMD([key2]),
            });
            const stdin = Readable.from(['phd', 'regular', 'mpu'].map(key => `${JSON.stringify({ bucket, key })}\n`));

            const { status, exitCode, logs } = await runScan(
                ['--keys-from-stdin', '--mpu-only', '--check-missing-sproxyd-keys'],
                { stdin },
            );

            expect(exitCode).toBe(0);
            expect(status).toMatchObject({
                // mpu
                objectsScanned: 1,
                // regular
                objectsSkipped: 1,
                objectsWithBrokenMetadata: 0,
            });
            expect(logs.filter(entry => entry.level === 'error')).toEqual([]);
            expect(fakeSproxyd.requests.filter(req => req.startsWith('HEAD '))).toEqual([
                `HEAD /${fakeSproxyd.alias}/${key2}`,
            ]);
        });

        it('should detect empty metadata and duplicate "versionId" fields of the objects given as input', async () => {
            const bucket = await setupBucket({
                'empty-md': '{}',
                'versioned': JSON.stringify(objectMD(newSproxydKeys(1), { versionId: 'v1' })).replace(
                    /}$/,
                    ',"versionId":"v2"}',
                ),
                // empty object, not to be reported
                'empty': objectMD([], { 'content-length': 0, 'location': null }),
            });
            const stdin = Readable.from(
                [
                    { bucket, key: 'empty-md' },
                    { bucket, key: 'versioned' },
                    { bucket, key: 'empty' },
                ].map(item => `${JSON.stringify(item)}\n`),
            );

            const { status, exitCode, logs } = await runScan(['--keys-from-stdin'], { stdin });

            expect(exitCode).toBe(104);
            expect(status).toMatchObject({
                objectsScanned: 3,
                objectsWithEmptyMetadata: 1,
                objectsWithDupVersionIds: 1,
                objectsWithBrokenMetadata: 0,
            });
            expect(findLogs(logs, 'object with empty metadata found').map(entry => entry.data.objectUrl)).toEqual([
                `s3://${bucket}/empty-md`,
            ]);
            expect(
                findLogs(logs, 'object master metadata with duplicate "versionId" field found').map(
                    entry => entry.data.objectUrl,
                ),
            ).toEqual([`s3://${bucket}/versioned`]);
        });
    });
});
