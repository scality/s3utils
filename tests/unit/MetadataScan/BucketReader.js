const http = require('http');
const { promisify } = require('util');

const { BucketReader, BucketDeletedError } = require('../../../MetadataScan/BucketReader');

const ID_URL = '/_/buckets/bucket/id';
const INFO_URL = '/_/raft_sessions/3/info';
const VFORMAT_URL = '/_/buckets/bucket/vFormat';
const LISTING_URL = '/default/bucket/bucket?listingType=Basic&maxKeys=2&gt=a';

describe('BucketReader', () => {
    const agent = new http.Agent();
    let server;
    // responses of the fake server, as [statusCode, body, statusMessage]
    // keyed by path
    let routes;
    let requests;
    let getVFormat;
    let listEntries;

    beforeAll(done => {
        // serves both the bucketd and the repd admin routes
        server = http.createServer((req, res) => {
            requests.push(req.url);
            const [statusCode, body, statusMessage] = routes[req.url] || [404, '{}', 'RouteNotFound'];
            res.writeHead(statusCode, statusMessage);
            res.end(body);
        });
        server.listen(0, '127.0.0.1', () => {
            const hostport = `127.0.0.1:${server.address().port}`;
            const reader = new BucketReader(hostport, { agent }, 2, { times: 2, interval: 1 });
            getVFormat = promisify(reader.getVFormat.bind(reader));
            listEntries = promisify(reader.listEntries.bind(reader));
            done();
        });
    });

    afterAll(done => {
        agent.destroy();
        server.close(done);
    });

    beforeEach(() => {
        requests = [];
        routes = {
            [ID_URL]: [200, '3'],
            [INFO_URL]: [
                200,
                JSON.stringify({ leader: { host: '127.0.0.1', port: 1, adminPort: server.address().port } }),
            ],
            [VFORMAT_URL]: [200, '{"vFormat":"v1"}'],
            [LISTING_URL]: [200, JSON.stringify([{ key: 'b', value: '{}' }])],
        };
    });

    describe('getVFormat', () => {
        it('should get the versioning key format from the raft session leader', async () => {
            await expect(getVFormat('bucket')).resolves.toBe('v1');
            expect(requests).toEqual([ID_URL, INFO_URL, VFORMAT_URL]);
        });

        it('should fail without retrying if the bucket does not exist', async () => {
            routes[ID_URL] = [404, '{}', 'DBNotFound'];
            await expect(getVFormat('bucket')).rejects.toBeInstanceOf(BucketDeletedError);
            expect(requests).toEqual([ID_URL]);
        });

        it('should fail without retrying if the leader does not serve the route', async () => {
            delete routes[VFORMAT_URL];
            const err = await getVFormat('bucket').catch(e => e);
            expect(err).toMatchObject({ statusCode: 404, statusMessage: 'RouteNotFound' });
            expect(err).not.toBeInstanceOf(BucketDeletedError);
            expect(requests).toEqual([ID_URL, INFO_URL, VFORMAT_URL]);
        });

        it('should fail after retrying if bucketd is not connected to the raft session leader', async () => {
            routes[INFO_URL] = [200, '{"connected":[]}'];
            await expect(getVFormat('bucket')).rejects.toThrow('bucketd is not connected to the raft session leader');
            expect(requests).toEqual([ID_URL, INFO_URL, ID_URL, INFO_URL]);
        });

        it('should fail after retrying if the leader returns an error', async () => {
            routes[VFORMAT_URL] = [500, '{}'];
            await expect(getVFormat('bucket')).rejects.toMatchObject({ statusCode: 500 });
            expect(requests.filter(url => url === VFORMAT_URL)).toHaveLength(2);
        });
    });

    describe('listEntries', () => {
        const setListing = (range, keys) => {
            const url = `/default/bucket/bucket?listingType=Basic&maxKeys=2&${range}`;
            routes[url] = [200, JSON.stringify(keys.map(key => ({ key, value: '{}' })))];
        };

        it('should list entries with their object key and version ID', async () => {
            setListing('gt=a', ['b', 'b\0']);
            await expect(listEntries('bucket', { vFormat: 'v0', gt: 'a' })).resolves.toEqual({
                entries: [
                    { key: 'b', objectKey: 'b', versionId: undefined, value: '{}' },
                    { key: 'b\0', objectKey: 'b', versionId: 'null', value: '{}' },
                ],
                isTruncated: true,
                lastKey: 'b\0',
            });
            setListing('gt=b%00', ['b\0v1']);
            await expect(listEntries('bucket', { vFormat: 'v0', gt: 'b\0' })).resolves.toEqual({
                entries: [{ key: 'b\0v1', objectKey: 'b', versionId: 'v1', value: '{}' }],
                isTruncated: false,
                lastKey: 'b\0v1',
            });
        });

        it('should skip replay keys', async () => {
            setListing('gt=a', ['\x7fRreplay1', '\x7fRreplay2']);
            await expect(listEntries('bucket', { vFormat: 'v0', gt: 'a' })).resolves.toEqual({
                entries: [],
                isTruncated: true,
                lastKey: '\x7fRreplay2',
            });
        });

        it.each([
            [{}, 'gte=%7FM&lt=%7FN'],
            [{ gt: 'a' }, 'lt=%7FN&gt=%7FMa'],
            [{ gte: 'a', lt: 'c' }, 'gte=%7FMa&lt=%7FMc'],
        ])('should list master keys of v1 buckets without their prefix, with range %j', async (range, dbRange) => {
            setListing(dbRange, ['\x7fMb']);
            await expect(listEntries('bucket', { vFormat: 'v1', ...range })).resolves.toEqual({
                entries: [{ key: 'b', objectKey: 'b', versionId: undefined, value: '{}' }],
                isTruncated: false,
                lastKey: 'b',
            });
        });

        it('should fail without retrying if the bucket does not exist', async () => {
            routes[LISTING_URL] = [404, '{}', 'DBNotFound'];
            await expect(listEntries('bucket', { vFormat: 'v0', gt: 'a' })).rejects.toBeInstanceOf(BucketDeletedError);
            expect(requests).toEqual([LISTING_URL]);
        });

        it('should fail after retrying if bucketd returns an error', async () => {
            routes[LISTING_URL] = [500, '{}'];
            await expect(listEntries('bucket', { vFormat: 'v0', gt: 'a' })).rejects.toMatchObject({ statusCode: 500 });
            expect(requests).toEqual([LISTING_URL, LISTING_URL]);
        });
    });
});
