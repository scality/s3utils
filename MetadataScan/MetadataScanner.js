const http = require('http');
const { http: httpArsn } = require('httpagent');
const async = require('async');
const { URL } = require('url');
const jsonStream = require('JSONStream');

const { jsutil, versioning } = require('arsenal');

const getObjectURL = require('./getObjectURL');
const getBucketdURL = require('./getBucketdURL');
const FindDuplicateSproxydKeys = require('./FindDuplicateSproxydKeys');
const validateLocations = require('./validateLocations');
const BlockDigestsStream = require('../CompareRaftMembers/BlockDigestsStream');
const BlockDigestsStorage = require('../CompareRaftMembers/BlockDigestsStorage');

// To check duplicate sproxyd keys while coping with out-of-order
// checks due to concurrency as well as duplicate keys straddling
// across multiple versions, we need to maintain duplicate info for a
// window of versions that is not too small to be confident we can
// catch all cases.
const DUPLICATE_KEYS_WINDOW_SIZE = 10000;

/**
 * Error caused by an invalid usage of the script, reported along
 * with the usage text
 */
class UsageError extends Error {}

/**
 * Error caused by the scan being aborted through its abort signal
 *
 * It is not retried, so that it propagates through the scan
 * functions and stops further processing. It can also be given as
 * the abort reason, to have its message logged when the scan stops.
 */
class AbortedError extends Error {
    /**
     * @param {string} [message] - reason for the abort, e.g.
     * "interrupted by signal SIGTERM"
     */
    constructor(message = 'scan aborted') {
        super(message);
    }
}

/**
 * Scan the metadata of objects in S3 buckets through bucketd, and
 * optionally check that their sproxyd keys exist
 *
 * A scanner runs a single scan: create a new instance for each scan.
 */
class MetadataScanner {
    /**
     * @param {object} config - scan configuration, see getConfig()
     * @param {object} params - scan dependencies
     * @param {werelogs.Logger} params.log - logger
     * @param {stream.Readable} [params.stdin] - input stream of
     * objects to scan, used with the "keysFromStdin" option
     * @param {AbortSignal} [params.signal] - signal to abort the scan
     */
    constructor(config, { log, stdin, signal }) {
        this.config = config;
        this.log = log;
        this.stdin = stdin;
        this.signal = signal;
        this.httpAgent = new httpArsn.Agent({
            keepAlive: true,
        });

        this.status = {
            objectsSkipped: 0,
            objectsScanned: 0,
            objectsWithMissingKeys: 0,
            objectsWithDupKeys: 0,
            objectsWithEmptyMetadata: 0,
            objectsWithDupVersionIds: 0,
            objectsWithBrokenMetadata: 0,
            objectsErrors: 0,
            bucketInProgress: null,
            KeyMarker: '',
            bucketsDeleted: 0,
        };
        this.remainingBuckets = config.buckets || [];
        this.sproxydAlias = undefined;
        // used to skip versions that have already been processed as master key
        this.lastMasterKey = undefined;
        this.lastMasterVersionId = undefined;
        // helper to detect duplicate sproxyd keys
        this.findDuplicateSproxydKeys = undefined;
        this.progressTimer = undefined;
        this.onAbort = () => this.stop();

        // digests stream, to create block digests from a stream of key/value pairs
        this.digestsStream = undefined;
        this.levelStream = undefined;
        if (config.listingDigestsOutputDir) {
            this.digestsStream = new BlockDigestsStream({ blockSize: config.listingDigestsBlockSize });
            this.levelStream = new BlockDigestsStorage({ levelPath: config.listingDigestsOutputDir });
            this.digestsStream.pipe(this.levelStream);
        }
    }

    /**
     * Run the scan
     *
     * @param {function} cb - callback(err, status): err is a
     * UsageError for invalid options, an AbortedError if the scan was
     * aborted through the abort signal, or another error if the scan
     * could not complete; status holds the scan counters
     * @return {undefined}
     */
    run(cb) {
        const { config, signal } = this;
        // registered before any other abort listener from the scan
        // methods, so that the last status is logged first
        if (signal) {
            signal.addEventListener('abort', this.onAbort, { once: true });
        }
        this.progressTimer = setInterval(() => this.logProgress('progress update'), config.logProgressInterval * 1000);
        async.series(
            [
                done => {
                    if (!config.checkMissingSproxydKeys) {
                        return done();
                    }
                    return this._getSproxydAlias(done);
                },
                done => this._raftSessionsToBuckets(done),
                done => {
                    if (config.fromUrl) {
                        try {
                            this._setupFromUrl(config.fromUrl);
                        } catch (err) {
                            return done(err);
                        }
                    }
                    if (config.keysFromStdin) {
                        return this._consumeStdin(done);
                    }
                    return async.eachSeries(
                        this.remainingBuckets,
                        (bucket, bucketDone) => this._listBucket(bucket, bucketDone),
                        done,
                    );
                },
                done => {
                    if (!this.digestsStream) {
                        return done();
                    }
                    this.digestsStream.end();
                    return this._waitForEvent(this.levelStream, 'finish', done);
                },
            ],
            err => {
                if (signal) {
                    signal.removeEventListener('abort', this.onAbort);
                }
                this._releaseResources();

                // the last status of an aborted scan is logged by stop()
                if (err instanceof UsageError || err instanceof AbortedError) {
                    return cb(err);
                }
                if (err) {
                    this.log.error('an error occurred during scan', {
                        error: { message: err.message },
                    });
                    this.logProgress('last status');
                    return cb(err);
                }
                this.logProgress('completed scan');
                return cb(null, this.status);
            },
        );
    }

    /**
     * Stop a running scan, logging its last status
     *
     * Called when the abort signal is aborted: in-flight requests are
     * aborted by the signal, and the scan methods stop with an
     * AbortedError. The scan is not meant to be resumed afterwards.
     *
     * @return {undefined}
     */
    stop() {
        if (this.digestsStream) {
            this.digestsStream.destroy();
        }
        const { reason } = this.signal;
        this.log.info('stopping execution', {
            reason: reason instanceof AbortedError ? reason.message : undefined,
        });
        this.logProgress('last status');
        this._releaseResources();
    }

    /**
     * Log the scan status counters and current position
     *
     * @param {string} message - log message
     * @return {undefined}
     */
    logProgress(message) {
        const { log, config, status } = this;
        log.info(message, {
            skipped: status.objectsSkipped,
            scanned: status.objectsScanned,
            haveMissingKeys: config.checkMissingSproxydKeys ? status.objectsWithMissingKeys : undefined,
            haveDupKeys: status.objectsWithDupKeys,
            haveEmptyMetadata: status.objectsWithEmptyMetadata,
            haveDupVersionIds: status.objectsWithDupVersionIds,
            haveBrokenMetadata: status.objectsWithBrokenMetadata,
            errors: status.objectsErrors,
            url: getObjectURL(status.bucketInProgress, status.KeyMarker),
        });
    }

    /**
     * Release the resources that would keep the process alive
     *
     * @return {undefined}
     */
    _releaseResources() {
        clearInterval(this.progressTimer);
        this.httpAgent.destroy();
    }

    /**
     * Restrict the buckets to scan and set the initial listing marker
     * from the FROM_URL option
     *
     * @param {string} fromUrl - URL to resume from ("s3://bucket[/key]")
     * @return {undefined}
     * @throws {UsageError} - if the URL is invalid or its bucket is not
     * part of the buckets to scan
     */
    _setupFromUrl(fromUrl) {
        if (!fromUrl.startsWith('s3://')) {
            throw new UsageError('FROM_URL must start with "s3://"');
        }
        const trimmed = fromUrl.slice(5);
        const sep = trimmed.indexOf('/');
        const bucket = sep !== -1 ? trimmed.slice(0, sep) : trimmed;
        const bucketIndex = this.remainingBuckets.indexOf(bucket);
        if (bucketIndex === -1) {
            throw new UsageError(
                `FROM_URL bucket ${bucket} ` +
                    `${this.config.buckets ? 'is not in BUCKETS' : 'does not belong to RAFT_SESSIONS'}`,
            );
        }
        this.remainingBuckets = this.remainingBuckets.slice(bucketIndex);
        const encodedKey = trimmed.slice(bucket.length + 1);
        this.status.KeyMarker = decodeURI(encodedKey);
    }

    /**
     * Wrap a callback so that it gets called with an AbortedError if the
     * scan gets aborted before the operation completes
     *
     * @param {function} stopOperation - called when the scan gets aborted
     * before completion, to stop the ongoing operation
     * @param {function} cb - callback(err, ...args): called once, with an
     * AbortedError if the scan got aborted, otherwise with the arguments
     * passed to the returned function
     * @return {function} - callback to invoke when the operation completes
     */
    _abortableCallback(stopOperation, cb) {
        const { signal } = this;
        const done = jsutil.once((...args) => {
            if (signal) {
                signal.removeEventListener('abort', onAbort);
            }
            cb(...args);
        });
        function onAbort() {
            stopOperation();
            done(new AbortedError());
        }
        if (signal) {
            if (signal.aborted) {
                process.nextTick(onAbort);
            } else {
                signal.addEventListener('abort', onAbort, { once: true });
            }
        }
        return done;
    }

    /**
     * Wait for an event to be emitted, unless the scan gets aborted first
     *
     * @param {EventEmitter} emitter - emitter of the event
     * @param {string} event - event name, must be emitted without
     * arguments (e.g. "drain" or "finish"), as they would be passed to cb
     * @param {function} cb - callback(err): err is an AbortedError if
     * the scan got aborted before the event was emitted
     * @return {undefined}
     */
    _waitForEvent(emitter, event, cb) {
        const done = this._abortableCallback(() => emitter.off(event, done), cb);
        emitter.once(event, done);
    }

    /**
     * Send an HTTP request and read its response body
     *
     * @param {string} method - HTTP method
     * @param {string} url - request URL
     * @param {function} cb - callback(err, res): err is an AbortedError
     * if the request got aborted by the signal; res.body holds the
     * response body, except for HEAD requests
     * @return {undefined}
     */
    _httpRequest(method, url, cb) {
        const { httpAgent: agent, signal } = this;
        const cbOnce = jsutil.once((err, res) => {
            if (err && signal && signal.aborted) {
                return cb(new AbortedError());
            }
            return cb(err, res);
        });
        const urlObj = new URL(url);
        const req = http.request(
            {
                hostname: urlObj.hostname,
                port: urlObj.port,
                path: `${urlObj.pathname}${urlObj.search}`,
                method,
                agent,
                signal,
            },
            res => {
                if (method === 'HEAD') {
                    return cbOnce(null, res);
                }
                const chunks = [];
                res.on('data', chunk => chunks.push(chunk));
                res.once('end', () => {
                    const body = chunks.join('');
                    // eslint-disable-next-line no-param-reassign
                    res.body = body;
                    return cbOnce(null, res);
                });
                res.once('error', err =>
                    cbOnce(new Error(`error reading response from HTTP request to ${url}: ${err.message}`)),
                );
                return undefined;
            },
        );
        req.once('error', err => cbOnce(new Error(`error sending HTTP request to ${url}: ${err.message}`)));
        req.end();
    }

    _getSproxydAlias(cb) {
        const url = `http://${this.config.sproxydHostport}/.conf`;
        this._httpRequest('GET', url, (err, res) => {
            if (err) {
                return cb(err);
            }
            if (res.statusCode !== 200) {
                return cb(new Error(`GET ${url} returned status ${res.statusCode}`));
            }
            const resp = JSON.parse(res.body);
            this.sproxydAlias = resp['ring_driver:0'].alias;
            return cb();
        });
    }

    _raftSessionsToBuckets(cb) {
        if (!this.config.raftSessions) {
            return cb();
        }
        const rsList = this.config.raftSessions;
        return async.each(
            rsList,
            (rs, done) => {
                const url = `http://${this.config.bucketdHostport}/_/raft_sessions/${rs}/bucket`;
                this._httpRequest('GET', url, (err, res) => {
                    if (err) {
                        return done(err);
                    }
                    if (res.statusCode !== 200) {
                        return done(new Error(`GET ${url} returned status ${res.statusCode}`));
                    }
                    const resp = JSON.parse(res.body);
                    this.remainingBuckets = this.remainingBuckets.concat(
                        resp.filter(bucket => !bucket.startsWith('mpuShadowBucket') && bucket !== 'users..bucket'),
                    );
                    return done();
                });
            },
            cb,
        );
    }

    _fetchObjectLocations(bucket, objectKey, cb) {
        const url = getBucketdURL(this.config.bucketdHostport, {
            Bucket: bucket,
            Key: objectKey,
        });
        this._httpRequest('GET', url, (err, res) => {
            if (err) {
                return cb(err);
            }
            if (res.statusCode !== 200) {
                return cb(new Error(`GET ${url} returned status ${res.statusCode}`));
            }
            const md = JSON.parse(res.body);
            return cb(null, md.location);
        });
    }

    _checkSproxydKeys(objectUrl, locations, cb) {
        const { config, log, status } = this;
        if (!validateLocations(objectUrl, locations, status, this.findDuplicateSproxydKeys)) {
            return process.nextTick(cb);
        }

        let keyError = false;
        let keyMissing = false;
        let dupKey = false;

        const onComplete = err => {
            if (err) {
                // only an AbortedError is passed here
                return cb(err);
            }
            status.objectsScanned += 1;
            if (keyError) {
                status.objectsErrors += 1;
            } else if (keyMissing) {
                status.objectsWithMissingKeys += 1;
            }
            if (dupKey) {
                status.objectsWithDupKeys += 1;
            }
            return cb();
        };

        const dupInfo = this.findDuplicateSproxydKeys.insertVersion(
            objectUrl,
            locations.map(loc => loc.key),
        );
        if (dupInfo) {
            log.error('duplicate sproxyd key found', {
                objectUrl,
                objectUrl2: dupInfo.objectId,
                sproxydKey: dupInfo.key,
            });
            dupKey = true;
        }
        if (!config.checkMissingSproxydKeys) {
            if (config.verbose) {
                locations.forEach(loc =>
                    log.info('sproxyd key', {
                        objectUrl,
                        sproxydKey: loc.key,
                    }),
                );
            }
            return process.nextTick(onComplete);
        }
        return async.eachSeries(
            locations,
            (loc, locDone) => {
                // existence check
                const sproxydUrl = `http://${config.sproxydHostport}/${this.sproxydAlias}/${loc.key}`;
                this._httpRequest('HEAD', sproxydUrl, (err, res) => {
                    if (err instanceof AbortedError) {
                        return locDone(err);
                    }
                    if (err) {
                        log.error('sproxyd check error', {
                            objectUrl,
                            sproxydKey: loc.key,
                            error: { message: err.message },
                        });
                        keyError = true;
                    } else if (res.statusCode === 404) {
                        log.error('sproxyd check reported missing key', {
                            objectUrl,
                            sproxydKey: loc.key,
                        });
                        keyMissing = true;
                    } else if (res.statusCode !== 200) {
                        log.error('sproxyd check returned HTTP error', {
                            objectUrl,
                            sproxydKey: loc.key,
                            httpCode: res.statusCode,
                        });
                        keyError = true;
                    } else if (config.verbose) {
                        log.info('sproxyd check returned success', {
                            objectUrl,
                            sproxydKey: loc.key,
                        });
                    }
                    return locDone();
                });
            },
            onComplete,
        );
    }

    _fetchAndCheckObject(bucket, itemKey, cb) {
        const objectUrl = getObjectURL(bucket, itemKey);
        return this._fetchObjectLocations(bucket, itemKey, (err, locations) => {
            if (err instanceof AbortedError) {
                return cb(err);
            }
            if (err) {
                this.log.error('error fetching object locations array', {
                    objectUrl,
                    error: { message: err.message },
                });
                this.status.objectsScanned += 1;
                this.status.objectsErrors += 1;
                return cb();
            }
            return this._checkSproxydKeys(objectUrl, locations, checkErr => {
                if (checkErr) {
                    return cb(checkErr);
                }
                return cb(null, locations);
            });
        });
    }

    _listBucketIter(bucket, cb) {
        const { config, log, status, digestsStream } = this;
        const url = getBucketdURL(config.bucketdHostport, {
            Bucket: bucket,
            MaxKeys: config.listingLimit,
            KeyMarker: status.KeyMarker,
        });
        this._httpRequest('GET', url, (err, res) => {
            if (err) {
                return cb(err);
            }

            if (res.statusCode === 404) {
                // the bucket was deleted during scan, so we continue to next bucket
                status.bucketsDeleted += 1;
                return cb(null, false);
            }

            if (res.statusCode !== 200) {
                return cb(new Error(`GET ${url} returned status ${res.statusCode}`));
            }
            const resp = JSON.parse(res.body);
            const { Contents, IsTruncated } = resp;

            return async.mapLimit(
                Contents,
                config.workers,
                (item, itemDone) => {
                    if (item.key.startsWith(versioning.VersioningConstants.DbPrefixes.Replay)) {
                        return itemDone();
                    }
                    const vidSepPos = item.key.lastIndexOf('\0');
                    const objectUrl = getObjectURL(bucket, item.key);
                    let digestKey = item.key;

                    const md = JSON.parse(item.value);
                    if (vidSepPos === -1) {
                        const reVersionIds = /"versionId":"([^"]*)"/g;
                        const versionIds = [];
                        while (true) {
                            const reVersionIdMatch = reVersionIds.exec(item.value);
                            if (!reVersionIdMatch) {
                                break;
                            }
                            versionIds.push(reVersionIdMatch[1]);
                        }
                        if (versionIds.length > 1) {
                            const versionedKey = `${item.key}\0${versionIds[0]}`;
                            const versionedKeyUrl = getObjectURL(bucket, versionedKey);
                            log.error('object master metadata with duplicate "versionId" field found', {
                                objectUrl,
                                firstVersionId: versionIds[0],
                                versionedKeyUrl,
                            });
                            status.objectsWithDupVersionIds += 1;
                            // replace with the (assumed legit) first version
                            // ID to allow correct skipping of version keys
                            md.versionId = versionIds[0];
                        }
                        this.lastMasterKey = item.key;
                        this.lastMasterVersionId = md.versionId;
                        if (md.versionId) {
                            digestKey = `${item.key}\0${md.versionId}`;
                        }
                    } else {
                        const masterKey = item.key.slice(0, vidSepPos);
                        if (masterKey === this.lastMasterKey && md.versionId === this.lastMasterVersionId) {
                            // we have already processed this versioned key as
                            // the master key, so skip it
                            this.findDuplicateSproxydKeys.skipVersion();
                            return itemDone();
                        }
                    }

                    if (item.value === '{}') {
                        log.error('object with empty metadata found', {
                            objectUrl,
                        });
                        status.objectsScanned += 1;
                        status.objectsWithEmptyMetadata += 1;
                        this.findDuplicateSproxydKeys.skipVersion();
                        return itemDone();
                    }

                    if (md.isPHD) {
                        // object is a Place Holder Delete (PHD)
                        this.findDuplicateSproxydKeys.skipVersion();
                        return itemDone();
                    }

                    const isNotMPU = md['content-md5'] && md['content-md5'].indexOf('-') === -1;

                    if (config.mpuOnly && isNotMPU) {
                        // not an MPU object
                        status.objectsSkipped += 1;
                        this.findDuplicateSproxydKeys.skipVersion();
                        return itemDone();
                    }

                    if (md['content-length'] === 0) {
                        // empty object
                        status.objectsScanned += 1;
                        this.findDuplicateSproxydKeys.skipVersion();
                        // empty objects should be included in the digest,
                        // hence returning their metadata to the map results
                        return itemDone(null, { key: digestKey, value: item.value });
                    }

                    // big MPUs may not have their location in the listing
                    // result, we need to fetch the locations array from
                    // bucketd explicitly in this case
                    if (md.location) {
                        return this._checkSproxydKeys(objectUrl, md.location, checkErr => {
                            if (checkErr) {
                                return itemDone(checkErr);
                            }
                            return itemDone(null, { key: digestKey, value: item.value });
                        });
                    }
                    return this._fetchAndCheckObject(bucket, item.key, (checkErr, location) => {
                        if (checkErr) {
                            return itemDone(checkErr);
                        }
                        if (location && digestsStream) {
                            // thanks to preservation of JS object attribute
                            // order, we can attach the locations array and
                            // reconstruct the metadata blob to match what is
                            // stored in the DB on disk. This is needed for
                            // the block digests to have a chance to match.
                            const fullMdBlob = JSON.stringify(Object.assign(md, { location }));
                            return itemDone(null, { key: digestKey, value: fullMdBlob });
                        }
                        // if there was an error fetching locations, just ignore the entry
                        return itemDone();
                    });
                },
                (itemsErr, items) => {
                    if (itemsErr) {
                        // only an AbortedError is passed here
                        return cb(itemsErr);
                    }
                    if (IsTruncated) {
                        status.KeyMarker = Contents[Contents.length - 1].key;
                    }
                    if (digestsStream) {
                        items.forEach(item => {
                            if (item) {
                                const { key, value } = item;
                                digestsStream.write({ key: `${bucket}/${key}`, value });
                            }
                        });
                    }
                    if (digestsStream && digestsStream.writableNeedDrain) {
                        return this._waitForEvent(digestsStream, 'drain', drainErr => cb(drainErr, IsTruncated));
                    }
                    return cb(null, IsTruncated);
                },
            );
        });
    }

    _listBucket(bucket, cb) {
        this.status.bucketInProgress = bucket;

        this.findDuplicateSproxydKeys = new FindDuplicateSproxydKeys(DUPLICATE_KEYS_WINDOW_SIZE);

        this.logProgress('start scanning bucket');
        async.doWhilst(
            done =>
                async.retry(
                    {
                        times: 100,
                        interval: 5000,
                        errorFilter: err => !(err instanceof AbortedError),
                    },
                    _done => this._listBucketIter(bucket, _done),
                    done,
                ),
            async IsTruncated => IsTruncated,
            err => {
                if (err instanceof AbortedError) {
                    // keep the scan position in the status, as the
                    // last status logged when stopping the scan
                    return cb(err);
                }
                this.status.bucketInProgress = null;
                this.status.KeyMarker = '';
                if (this.digestsStream) {
                    // flush the digests stream to output the last bucket block
                    this.digestsStream.flush();
                }
                return cb(err);
            },
        );
    }

    _consumeStdin(cb) {
        const { config, log, stdin } = this;
        this.findDuplicateSproxydKeys = new FindDuplicateSproxydKeys(DUPLICATE_KEYS_WINDOW_SIZE);

        const itemStream = stdin.pipe(jsonStream.parse());
        const done = this._abortableCallback(() => {
            stdin.unpipe(itemStream);
            itemStream.destroy();
        }, cb);
        let nParallel = 0;
        let streamDone = false;

        itemStream
            .on('data', item => {
                if (!item.bucket) {
                    log.error('missing "bucket" attribute in JSON stream item');
                    return undefined;
                }
                if (!item.key) {
                    log.error('missing "key" attribute in JSON stream item');
                    return undefined;
                }
                ++nParallel;
                if (nParallel === config.workers) {
                    itemStream.pause();
                }
                return this._fetchAndCheckObject(item.bucket, item.key, err => {
                    if (err) {
                        // only an AbortedError is passed here, the abort
                        // signal listener has already stopped the stream
                        return done(err);
                    }
                    if (nParallel === config.workers) {
                        itemStream.resume();
                    }
                    --nParallel;
                    if (nParallel === 0 && streamDone) {
                        done();
                    }
                    return undefined;
                });
            })
            .on('end', () => {
                streamDone = true;
                if (nParallel === 0) {
                    done();
                }
            })
            .on('error', err => {
                log.error('error parsing JSON input', {
                    error: err.message,
                });
                done(err);
            });
        return undefined;
    }
}

module.exports = {
    MetadataScanner,
    UsageError,
    AbortedError,
};
