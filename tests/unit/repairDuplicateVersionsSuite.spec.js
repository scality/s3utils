'use strict';

const http = require('http');

describe('repairDuplicateVersionsSuite::putObjectMetadata', () => {
    let putObjectMetadata;
    let server;
    let serverPort;
    let lastRequest;
    let responseStatus;

    beforeAll(done => {
        server = http.createServer((req, res) => {
            lastRequest = {
                method: req.method,
                path: req.url,
                headers: req.headers,
                body: '',
            };
            req.on('data', chunk => { lastRequest.body += chunk.toString('utf8'); });
            req.on('end', () => {
                res.writeHead(responseStatus);
                res.end();
            });
        });
        server.listen(0, '127.0.0.1', () => {
            serverPort = server.address().port;
            // OBJECT_REPAIR_BUCKETD_HOSTPORT is captured at module load time, so
            // set it before requiring the module via isolateModules.
            process.env.OBJECT_REPAIR_BUCKETD_HOSTPORT = `127.0.0.1:${serverPort}`;
            jest.isolateModules(() => {
                ({ putObjectMetadata } = require('../../repairDuplicateVersionsSuite'));
            });
            done();
        });
    });

    afterAll(done => {
        server.close(done);
    });

    beforeEach(() => {
        lastRequest = null;
        responseStatus = 200;
    });

    test('POSTs JSON-serialised metadata with multi-byte UTF-8 characters to the correct bucketd path', done => {
        const md = {
            'content-type': 'text/plain',
            'size': 42,
            'key': '日本語🎉',
        };
        putObjectMetadata('s3://mybucket/mykey', md, err => {
            expect(err).toBeFalsy();
            expect(lastRequest.method).toBe('POST');
            expect(lastRequest.path).toBe('/default/bucket/mybucket/mykey');
            expect(lastRequest.headers['content-type']).toBe('application/json');
            // in bytes, not characters
            expect(lastRequest.headers['content-length']).toBe(`${Buffer.byteLength(JSON.stringify(md))}`);
            expect(JSON.parse(lastRequest.body)).toEqual(md);
            done();
        });
    });

    test('calls back with error immediately when objectUrl does not start with "s3://"', done => {
        putObjectMetadata('http://mybucket/mykey', {}, err => {
            expect(err).toBeInstanceOf(Error);
            expect(err.message).toMatch(/malformed object URL/);
            expect(lastRequest).toBeNull(); // no HTTP request made
            done();
        });
    });

    test('calls back with error when bucketd returns a non-200 status', done => {
        responseStatus = 500;
        putObjectMetadata('s3://mybucket/mykey', {}, err => {
            expect(err).toBeInstanceOf(Error);
            expect(err.message).toMatch(/500/);
            done();
        });
    });
});

describe('repairDuplicateVersionsSuite::repairObject', () => {
    const SHARED_KEY = '75FB916EF57176F3C28532E120D5FB59BDCF8020';
    let repairObject;
    let server;
    let metadata;
    let written;

    beforeAll(done => {
        // serves both bucketd and sproxyd requests
        server = http.createServer((req, res) => {
            const chunks = [];
            req.on('data', chunk => chunks.push(chunk));
            req.on('end', () => {
                if (req.method === 'POST') {
                    written.push({ path: req.url, md: JSON.parse(Buffer.concat(chunks)) });
                }
                const body = req.method === 'GET' ? JSON.stringify(metadata[req.url]) || 'data' : '';
                res.writeHead(200, { 'content-length': body.length });
                res.end(body);
            });
        });
        server.listen(0, '127.0.0.1', () => {
            const hostport = `127.0.0.1:${server.address().port}`;
            process.env.OBJECT_REPAIR_BUCKETD_HOSTPORT = hostport;
            process.env.OBJECT_REPAIR_SPROXYD_HOSTPORT = hostport;
            jest.isolateModules(() => {
                ({ repairObject } = require('../../repairDuplicateVersionsSuite'));
            });
            done();
        });
    });

    afterAll(done => {
        delete process.env.OBJECT_REPAIR_SPROXYD_HOSTPORT;
        server.closeAllConnections();
        server.close(done);
    });

    test.each([
        ['a master key', 'obj', { versionId: 'v1 RG' }, 'obj?versionId=v1%20RG&isNull=false'],
        ['a null master key', 'obj', { versionId: 'v1', isNull: true }, 'obj?versionId=v1&isNull=true'],
        ['a non-versioned master key', 'obj', {}, 'obj'],
        ['a versioned key', 'obj?versionId=v1', { versionId: 'v1' }, 'obj?versionId=v1&isNull=false'],
        [
            'a versioned key of a null version',
            'obj?versionId=v1',
            { versionId: 'v1', isNull: true },
            'obj?versionId=v1&isNull=false',
        ],
        ['a null key', 'obj?versionId=null', { versionId: 'v1', isNull: true }, 'obj?versionId=null'],
    ])('writes the repaired metadata of %s', (_, objectPath, md, writtenPath, done) => {
        const location = [{ key: SHARED_KEY }];
        written = [];
        metadata = {
            [`/default/bucket/mybucket/${objectPath}`]: { ...md, location },
            '/default/bucket/mybucket/other': { versionId: 'v2', location },
        };
        const objInfo = { objectUrl: `s3://mybucket/${objectPath}`, objectUrl2: 's3://mybucket/other' };
        repairObject(objInfo, err => {
            expect(err).toBeFalsy();
            expect(written).toHaveLength(1);
            expect(written[0].path).toBe(`/default/bucket/mybucket/${writtenPath}`);
            expect(written[0].md).toMatchObject(md);
            expect(written[0].md.location[0].key).not.toBe(SHARED_KEY);
            done();
        });
    });

    test.each([
        ['objectUrl', { objectUrl: 's3://mybucket/obj%00v1', objectUrl2: 's3://mybucket/other' }],
        ['objectUrl2', { objectUrl: 's3://mybucket/other', objectUrl2: 's3://mybucket/obj%00v1' }],
    ])('returns an error if %s is the URL of a raw versioned key', (_, objInfo, done) => {
        const location = [{ key: SHARED_KEY }];
        written = [];
        metadata = {
            '/default/bucket/mybucket/obj%00v1': { versionId: 'v1', location },
            '/default/bucket/mybucket/other': { versionId: 'v2', location },
        };
        repairObject(objInfo, err => {
            expect(err.message).toContain('malformed object URL s3://mybucket/obj%00v1');
            expect(written).toEqual([]);
            done();
        });
    });
});
