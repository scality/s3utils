const fs = require('fs');
const { errors } = require('arsenal');
const { RaftJournalReader } = require('../../../ObjectRepair/DuplicateKeysIngestion');
const { bucketdAgent } = require('../../../repairDuplicateVersionsSuite');
const { subscribers } = require('../../../ObjectRepair/SproxydKeysSubscribers');

function getMockResponse(mockStatusCode) {
    const mockResponse = {
        statusCode: mockStatusCode,
    };
    if (Math.floor(mockStatusCode / 100) === 2) {
        const mockBody = fs.readFileSync(`${__dirname}/RaftJournalTestData.json`, 'utf8');
        mockResponse.body = mockBody;
    } else {
        mockResponse.body = '';
    }
    return mockResponse;
}

function getEmptyRsMockResponse() {
    const mockBody = JSON.stringify({
        info: {
            start: 1,
            cseq: 1,
            prune: 1,
        },
        log: [],
    });
    const mockResponse = {
        body: mockBody,
        statusCode: 200,
    };
    return mockResponse;
}

const mockHttpRequest = (err, res) => jest.fn((method, requestUrl, options, callback) => callback(err, res));

function setupJournalReader() {
    const reader = new RaftJournalReader(1, 10, 1, subscribers);
    reader.processor.insert = jest.fn().mockReturnValue(true);
    return reader;
}

describe('RaftJournalReader', () => {
    describe('::constructor', () => {
        const { env } = process;

        afterEach(() => {
            process.env = env;
        });

        test('should use an http URL without TLS configuration', () => {
            expect(setupJournalReader().url).toMatch(/^http:/);
        });

        test('should use an https URL with a TLS configuration', () => {
            process.env = {
                ...env,
                OBJECT_REPAIR_TLS_KEY_PATH: '/path/to/key',
                OBJECT_REPAIR_TLS_CERT_PATH: '/path/to/cert',
            };
            expect(setupJournalReader().url).toMatch(/^https:/);
        });
    });

    describe('::setBegin', () => {
        const reader = setupJournalReader();

        afterEach(() => {
            reader._httpRequest.mockReset();
        });

        test('when begin is undefined, begin = latest cseq - lookBack', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
            reader.begin = undefined;
            reader.lookBack = 5;

            reader.setBegin(err => {
                expect(err).toBe(undefined);
                expect(reader.begin).toEqual(reader.cseq - reader.lookBack);
                done();
            });
        });

        test('begin is at minimum 1, even with lookback > latest cseq', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
            reader.begin = undefined;
            reader.lookBack = Infinity;

            reader.setBegin(err => {
                expect(err).toBe(undefined);
                expect(reader.begin).toEqual(1);
                done();
            });
        });

        test('if begin is set from a previous call, use the existing begin and ignore lookBack', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
            reader.begin = 3;
            reader.lookBack = Infinity;

            reader.setBegin(err => {
                expect(err).toBe(undefined);
                expect(reader._httpRequest).not.toHaveBeenCalled();
                expect(reader.begin).toEqual(3);
                done();
            });
        });

        test('when begin is undefined and route returns an unexpected error', done => {
            reader._httpRequest = mockHttpRequest(new Error('OOPS'), undefined);
            reader.begin = undefined;

            reader.setBegin(err => {
                expect(err).toEqual(new Error('OOPS'));
                done();
            });
        });

        test('when begin is undefined and route returns a 416 HTTP status with empty response body', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(416));
            reader.begin = undefined;

            reader.setBegin(err => {
                expect(err).toBe(undefined);
                expect(reader.begin).toEqual(1);
                done();
            });
        });

        test('when begin is undefined and route returns a 500 HTTP status with empty response body', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(500));
            reader.begin = undefined;

            reader.setBegin(err => {
                expect(err).toEqual(errors.InternalError);
                done();
            });
        });

        test('when begin is undefined and route returns a 200 OK HTTP status with invalid JSON in response body', done => {
            reader._httpRequest = mockHttpRequest(null, {
                statusCode: 200,
                body: '{BADJSON}',
            });
            reader.begin = undefined;

            reader.setBegin(err => {
                expect(err).toEqual(errors.InternalError);
                done();
            });
        });
    });
    describe('::getBatch', () => {
        const reader = setupJournalReader(getMockResponse(200));
        afterEach(() => {
            reader._httpRequest.mockReset();
        });

        const returnedError = (err, body) => {
            expect(reader._httpRequest).toHaveBeenCalled();
            expect(reader._httpRequest).toHaveBeenCalledWith(
                'GET',
                expect.anything(),
                { agent: bucketdAgent },
                expect.anything(),
            );
            expect(err).not.toBe(null);
            expect(body).toBe(undefined);
        };

        test('should correctly read mocked data', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
            reader.getBatch((err, body) => {
                expect(reader._httpRequest).toHaveBeenCalled();
                expect(reader._httpRequest).toHaveBeenCalledWith(
                    'GET',
                    expect.anything(),
                    { agent: bucketdAgent },
                    expect.anything(),
                );
                expect(err).toBe(null);
                expect(body).not.toBe(null);
                expect(body.log).not.toBe(null);
                done();
            });
        });

        test('should return error with a non-200 status code', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(500));
            reader.getBatch((err, body) => {
                returnedError(err, body);
                done();
            });
        });

        test('should return error with a missing body', done => {
            reader._httpRequest = mockHttpRequest(null, { statusCode: 200 });
            reader.getBatch((err, body) => {
                returnedError(err, body);
                done();
            });
        });

        test('should return error with null response', done => {
            reader._httpRequest = mockHttpRequest(null, null);
            reader.getBatch((err, body) => {
                returnedError(err, body);
                done();
            });
        });

        // FIXME this special case should be taken care of once S3C-3928 is fixed
        test('should return error with response containing empty log', done => {
            reader._httpRequest = mockHttpRequest(null, getEmptyRsMockResponse());
            reader.getBatch((err, body) => {
                returnedError(err, body);
                done();
            });
        });

        test('should return error with response containing invalid JSON', done => {
            reader._httpRequest = mockHttpRequest(null, {
                statusCode: 200,
                body: '{BADJSON}',
            });
            reader.getBatch((err, body) => {
                returnedError(err, body);
                done();
            });
        });
    });

    describe('::processBatch', () => {
        const reader = setupJournalReader(getMockResponse(200));
        reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
        afterAll(() => reader._httpRequest.mockReset());

        reader.getBatch((err, body) => {
            reader.processBatch(body, (err, res) => {
                test('processes logs into a list of { objectKey, sproxydKeys }', () => {
                    expect(err).toBe(null);
                    expect(res).not.toBe(null);
                    expect(res).toBeInstanceOf(Array);
                    expect(res.length).toBeGreaterThan(1);
                });

                const obj = res[0];
                test('has correct objectKeys', () => {
                    expect(obj.objectKey).not.toBe(null);
                    expect(typeof obj.objectKey).toBe('string');
                    expect(obj.objectKey).toEqual('crr_testing/small-object-8\u000098364713705553999999RG001  1.26.11');
                });

                test('has correct sproxydKeys', () => {
                    expect(obj.sproxydKeys).not.toBe(null);
                    expect(obj.sproxydKeys).toBeInstanceOf(Array);
                    expect(obj.sproxydKeys.length).toBeGreaterThan(0);

                    const sproxydKey = obj.sproxydKeys[0];
                    expect(sproxydKey).toEqual('5D11385B6915C1ADC28532E120D5FB59964F4F20');
                });
            });
        });
    });

    describe('::updateStatus', () => {
        const reader = setupJournalReader(getMockResponse(200));
        reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
        afterAll(() => reader._httpRequest.mockReset());

        reader.getBatch((err, body) => {
            reader.processBatch(body, (err, extractedKeys) => {
                const oldBegin = reader.begin;
                const { insert } = reader.processor;

                reader.updateStatus(extractedKeys, () => {
                    test('updates sproxydKeysMap with processed keys', () => {
                        expect(reader._httpRequest).toHaveBeenCalled();
                        expect(insert).toHaveBeenCalled();
                        expect(insert).toHaveBeenCalledWith(
                            expect.anything(),
                            expect.anything(),
                            'source-bucket',
                        );
                    });

                    test('updates begin property in RaftJournalReader instance', () => {
                        const newBegin = reader.begin;
                        const { limit } = reader;
                        expect(newBegin).toEqual(Math.min(reader.cseq + 1, oldBegin + limit));
                    });
                });
            });
        });
    });

    describe('::runOnce', () => {
        const reader = setupJournalReader(getMockResponse(200));
        reader._httpRequest = mockHttpRequest(null, getMockResponse(200));
        afterEach(() => reader._httpRequest.mockReset());

        test('inserts correct sproxyd key data into SproxydKeyProcessor', done => {
            expect(reader.begin).toEqual(1);
            reader.runOnce((err, timeout) => {
                expect(err).toBe(null);
                expect(timeout).toBe(0);
                expect(reader._httpRequest).toHaveBeenCalled();
                expect(reader.processor.insert).toHaveBeenCalled();
                expect(reader.begin).toBeGreaterThan(1);
                done();
            });
        });

        const waitsFiveSeconds = (err, timeout) => {
            expect(err).not.toBe(null);
            expect(timeout).toBe(5000);
            expect(reader._httpRequest).toHaveBeenCalled();
            expect(reader.processor.insert).not.toHaveBeenCalled();
        };

        test('should set a timeout of 5000 milliseconds when there is any error during ingestion', done => {
            reader._httpRequest = mockHttpRequest(null, getMockResponse(500));
            reader.processor.insert.mockReset();
            reader.runOnce((err, timeout) => {
                waitsFiveSeconds(err, timeout);
                done();
            });
        });

        test('should set a timeout of 5000 milliseconds when there is no new data from raft journal', done => {
            reader._httpRequest = mockHttpRequest(null, null);
            reader.processor.insert.mockReset();
            reader.runOnce((err, timeout) => {
                waitsFiveSeconds(err, timeout);
                done();
            });
        });
    });
});
