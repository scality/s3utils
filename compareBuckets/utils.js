const async = require('async');
const { http: httpArsn } = require('httpagent');

const httpRequest = require('../utils/httpRequest');

const httpAgent = new httpArsn.Agent({
    keepAlive: true,
});

function getObjectURL(bucket, objectKey) {
    if (!bucket) {
        return 's3://';
    }
    if (!objectKey) {
        return `s3://${bucket}`;
    }
    return `s3://${bucket}/${encodeURI(objectKey)}`;
}

function getBucketdURL(hostPort, params) {
    let baseURL = `http://${hostPort}/default/bucket/${params.Bucket}`;
    if (params.Key !== undefined) {
        baseURL += `/${encodeURIComponent(params.Key)}`;
    }
    const queryParams = ['listingType=DelimiterMaster'];
    if (params.MaxKeys) {
        queryParams.push(`maxKeys=${params.MaxKeys}`);
    }
    if (params.KeyMarker !== undefined) {
        queryParams.push(`marker=${encodeURIComponent(params.KeyMarker)}`);
    }
    return `${baseURL}${queryParams.length > 0 ? '?' : ''}${queryParams.join('&')}`;
}

function listBucketMasterKeys(params, cb) {
    const {
        bucket, marker, hostPort, maxKeys,
    } = params;
    const url = getBucketdURL(hostPort, {
        Bucket: bucket,
        MaxKeys: maxKeys,
        KeyMarker: marker,
    });
    // TODO: get to a maxKeys number of master keys
    async.retry(
        {
            times: 100,
            interval: 5000,
        },
        done =>
            httpRequest('GET', url, { agent: httpAgent }, (err, res) => {
                if (err) {
                    return done(err);
                }
                if (res.statusCode !== 200) {
                    return done(new Error(`GET ${url} returned status ${res.statusCode}`));
                }
                const resp = JSON.parse(res.body);
                const { Contents, IsTruncated } = resp;
                let marker = '';
                if (IsTruncated) {
                    marker = Contents[Contents.length - 1].key;
                }
                return done(null, IsTruncated, marker, Contents);
            }),
        cb,
    );
}

module.exports = {
    listBucketMasterKeys,
    getBucketdURL,
    getObjectURL,
};
