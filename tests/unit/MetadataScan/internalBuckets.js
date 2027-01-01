const { isInternalBucket, isMpuPart } = require('../../../MetadataScan/internalBuckets');

const UPLOAD_ID = '1294a62d104c4858ba114207346d45a1';

describe('internalBuckets', () => {
    test.each([
        ['mpuShadowBucketfoo', true],
        ['users..bucket', true],
        ['foo', false],
        ['foo-mpuShadowBucket', false],
    ])('isInternalBucket(%j) should return %j', (bucket, expected) => {
        expect(isInternalBucket(bucket)).toBe(expected);
    });

    test.each([
        ['an MPU part', 'mpuShadowBucketfoo', `${UPLOAD_ID}..|..00001`, true],
        ['an overview key', 'mpuShadowBucketfoo', `overview..|..key..|..${UPLOAD_ID}`, false],
        [
            'the overview key of an object named like a part',
            'mpuShadowBucketfoo',
            `overview..|..${UPLOAD_ID}..|..00001`,
            false,
        ],
        ['a part of an external backend', 'mpuShadowBucketfoo', 'VXBsb2FkIElE..|..00001', false],
        ['an object named like a part', 'foo', `${UPLOAD_ID}..|..00001`, false],
    ])('isMpuPart() with %s', (desc, bucket, key, expected) => {
        expect(isMpuPart(bucket, key)).toBe(expected);
    });
});
