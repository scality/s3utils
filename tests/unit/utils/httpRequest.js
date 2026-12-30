const http = require('http');

const AbortedError = require('../../../utils/AbortedError');
const httpRequest = require('../../../utils/httpRequest');

// also covers the async httpRequest(), which it is the callback version of
describe('httpRequest with callback', () => {
    let server;
    let baseUrl;
    let handler;

    beforeAll(done => {
        server = http.createServer((req, res) => handler(req, res));
        server.listen(0, '127.0.0.1', () => {
            baseUrl = `http://127.0.0.1:${server.address().port}`;
            done();
        });
    });

    afterAll(done => {
        server.close(done);
    });

    it('should decode a multi-byte character split across chunks', done => {
        const body = Buffer.from('key-😀');
        handler = (req, res) => {
            res.write(body.subarray(0, -2));
            // let the client receive the first chunk alone
            setTimeout(() => res.end(body.subarray(-2)), 100);
        };
        httpRequest('GET', baseUrl, {}, (err, res) => {
            expect(err).toBeNull();
            expect(res.body).toBe('key-😀');
            done();
        });
    });

    it.each([
        ['', '/'],
        ['?a=b', '/?a=b'],
        ['/bucket/foo%2Fbar?versionId=v1%20', '/bucket/foo%2Fbar?versionId=v1%20'],
        ['/bucket/a b\u{1f600}', '/bucket/a%20b%F0%9F%98%80'],
    ])('should request the path and query string of the URL: "%s"', (path, expectedPath, done) => {
        handler = (req, res) => res.end(req.url);
        httpRequest('GET', `${baseUrl}${path}`, {}, (err, res) => {
            expect(err).toBeNull();
            expect(res.body).toBe(expectedPath);
            done();
        });
    });

    it('should send headers and a body', done => {
        handler = (req, res) => {
            const { 'content-type': contentType, 'content-length': contentLength } = req.headers;
            res.write(`${req.method} ${contentType} ${contentLength} `);
            req.pipe(res);
        };
        const options = { headers: { 'content-type': 'text/plain' }, body: 'é' };
        httpRequest('POST', baseUrl, options, (err, res) => {
            expect(err).toBeNull();
            expect(res.body).toBe('POST text/plain 2 é');
            done();
        });
    });

    it('should return responses with a 5xx status', done => {
        handler = (req, res) => {
            res.writeHead(503);
            res.end('unavailable');
        };
        httpRequest('GET', baseUrl, {}, (err, res) => {
            expect(err).toBeNull();
            expect(res.statusCode).toBe(503);
            expect(res.body).toBe('unavailable');
            done();
        });
    });

    it('should return an AbortedError when aborted by the signal', done => {
        const abortController = new AbortController();
        handler = () => abortController.abort();
        httpRequest('GET', baseUrl, { signal: abortController.signal }, err => {
            expect(err).toBeInstanceOf(AbortedError);
            done();
        });
    });

    it('should return the code of a request error', done => {
        handler = req => req.socket.destroy();
        httpRequest('GET', baseUrl, {}, err => {
            expect(err.message).toContain(`error sending HTTP request to ${baseUrl}`);
            expect(err.code).toBe('ECONNRESET');
            done();
        });
    });
});
