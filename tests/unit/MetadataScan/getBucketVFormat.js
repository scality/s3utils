const http = require('http');
const { promisify } = require('util');

const getBucketVFormat = promisify(require('../../../MetadataScan/getBucketVFormat'));

describe('getBucketVFormat', () => {
    let server;
    let hostport;
    // responses of the fake server, as [statusCode, body, statusMessage]
    // keyed by path
    let routes;
    const requestOptions = { agent: new http.Agent() };

    beforeAll(done => {
        // serves both the bucketd and the repd admin routes
        server = http.createServer((req, res) => {
            const [statusCode, body, statusMessage] = routes[req.url] || [404, '{}', 'RouteNotFound'];
            res.writeHead(statusCode, statusMessage);
            res.end(body);
        });
        server.listen(0, '127.0.0.1', () => {
            hostport = `127.0.0.1:${server.address().port}`;
            done();
        });
    });

    afterAll(done => {
        requestOptions.agent.destroy();
        server.close(done);
    });

    beforeEach(() => {
        routes = {
            '/_/buckets/bucket/id': [200, '3'],
            '/_/raft_sessions/3/info': [
                200,
                JSON.stringify({ leader: { host: '127.0.0.1', port: 1, adminPort: server.address().port } }),
            ],
            '/_/buckets/bucket/vFormat': [200, '{"vFormat":"v1"}'],
        };
    });

    it('should get the versioning key format from the raft session leader', async () => {
        await expect(getBucketVFormat(requestOptions, hostport, 'bucket')).resolves.toEqual('v1');
    });

    it('should fail with bucketNotFound set if the bucket does not exist', async () => {
        routes['/_/buckets/bucket/id'] = [404, '{}', 'DBNotFound'];
        await expect(getBucketVFormat(requestOptions, hostport, 'bucket')).rejects.toMatchObject({
            statusCode: 404,
            bucketNotFound: true,
        });
    });

    it('should fail without bucketNotFound set if the leader does not serve the route', async () => {
        delete routes['/_/buckets/bucket/vFormat'];
        const err = await getBucketVFormat(requestOptions, hostport, 'bucket').catch(e => e);
        expect(err).toMatchObject({ statusCode: 404, statusMessage: 'RouteNotFound' });
        expect(err.bucketNotFound).toBeUndefined();
    });

    it('should fail if bucketd is not connected to the raft session leader', async () => {
        routes['/_/raft_sessions/3/info'] = [200, '{"connected":[]}'];
        await expect(getBucketVFormat(requestOptions, hostport, 'bucket')).rejects.toThrow(
            'bucketd is not connected to the raft session leader',
        );
    });

    it('should fail if the leader returns an error', async () => {
        routes['/_/buckets/bucket/vFormat'] = [500, '{}'];
        await expect(getBucketVFormat(requestOptions, hostport, 'bucket')).rejects.toMatchObject({ statusCode: 500 });
    });
});
