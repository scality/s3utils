const { getInfVid } = require('@scality/arsenal').versioning.VersionID;
const {
    isTruncatedJSONError,
    parseMetadata,
    hasTrailingWhitespace,
    isInfiniteVersionIdStub,
} = require('../../../MetadataScan/parseMetadata');

describe('MetadataScan/parseMetadata', () => {
    test('should return the parsed metadata of valid JSON', () => {
        expect(parseMetadata('{"content-length":1,"location":[{"key":"k"}]}')).toEqual({
            md: { 'content-length': 1, 'location': [{ key: 'k' }] },
        });
    });

    // these cases pin the V8 error messages that isTruncatedJSONError()
    // relies on: a failure means they changed in a new Node.js version
    test.each([
        ['empty value', ''],
        ['whitespace only', '  '],
        ['after a property name', '{"content-length":'],
        ['in a property name', '{"content-le'],
        ['in a string value', '{"location":[{"key":"0123'],
        ['in a number', '{"content-length":12'],
        ['after a decimal point', '{"content-length":1.'],
        ['after a minus sign', '{"content-length":-'],
        ['in a literal', '{"isPHD":tr'],
        ['in a unicode escape', '{"key":"\\u00'],
        ['after a complete property', '{"content-length":1'],
        ['in an array', '{"location":[{"key":"k"},'],
        ['in a multi-byte character, decoded as a replacement character', '{"key":"�'],
        ['with trailing whitespace', '{"content-length":1  '],
    ])('should detect truncated metadata: %s', (_desc, value) => {
        const { md, error, truncated } = parseMetadata(value);
        expect(md).toBeUndefined();
        expect(error).toBeInstanceOf(SyntaxError);
        expect(truncated).toBe(true);
    });

    test.each([
        ['an unexpected token', '{"content-length":x}'],
        ['an unquoted property name', '{content-length:1}'],
        ['a trailing comma', '{"content-length":1,}'],
        ['a missing comma', '{"content-length":1 "location":[]}'],
        ['data after the JSON value', '{"content-length":1}}'],
        ['two concatenated values', '{"content-length":1}{"content-length":1'],
        ['a control character in a string', '{"key":"\u0001"}'],
        ['a bad escape sequence', '{"key":"\\x"}'],
        ['an invalid character right before the end', '{"content-length":1x'],
        ['an unexpected token quoted with a fake position in the error', 'a at position 99'],
    ])('should detect invalid JSON metadata that is not truncated: %s', (_desc, value) => {
        const { md, error, truncated } = parseMetadata(value);
        expect(md).toBeUndefined();
        expect(error).toBeInstanceOf(SyntaxError);
        expect(truncated).toBe(false);
    });

    test.each([
        ['null', 'null', 'metadata is null, not a JSON object'],
        ['an array', '[{"content-length":1}]', 'metadata is an array, not a JSON object'],
        ['a string', '"content-length"', 'metadata is a string, not a JSON object'],
        ['a number', '12', 'metadata is a number, not a JSON object'],
        ['a boolean', 'true', 'metadata is a boolean, not a JSON object'],
    ])('should detect valid JSON metadata that is not an object: %s', (_desc, value, message) => {
        const { md, error, truncated } = parseMetadata(value);
        expect(md).toBeUndefined();
        expect(error.message).toBe(message);
        expect(truncated).toBe(false);
    });

    test('should accept trailing whitespace, checked by hasTrailingWhitespace()', () => {
        expect(parseMetadata('{"content-length":1}\n')).toEqual({ md: { 'content-length': 1 } });
    });

    test.each([
        ['a newline', '{"content-length":1}\n', true],
        ['a carriage return and newline', '{"content-length":1}\r\n', true],
        ['a space', '{"content-length":1} ', true],
        ['a tab', '{"content-length":1}\t', true],
        ['several whitespace characters', '{"content-length":1}\n\n', true],
        ['no whitespace', '{"content-length":1}', false],
        ['whitespace inside the object only', '{ "content-length": 1 }', false],
    ])('hasTrailingWhitespace should detect whitespace after the JSON object: %s', (_desc, value, expected) => {
        expect(hasTrailingWhitespace(value)).toBe(expected);
    });

    test.each([
        ['an infinite version ID and isNull', { versionId: '99999999999999999999RG001  ', isNull: true }, true],
        ['in another attribute order', { isNull: true, versionId: '99999999999999999999RG002  ' }, true],
        ['isNull false', { versionId: '99999999999999999999RG001  ', isNull: false }, false],
        ['no isNull', { versionId: '99999999999999999999RG001  ' }, false],
        [
            'another attribute',
            { 'versionId': '99999999999999999999RG001  ', 'isNull': true, 'content-length': 0 },
            false,
        ],
        ['a regular version ID', { versionId: '98236373917372999999RG001  ', isNull: true }, false],
        ['an infinite version ID too short', { versionId: '99999999999999999999RG001', isNull: true }, false],
        ['a non-string version ID', { versionId: 1, isNull: true }, false],
    ])(
        'isInfiniteVersionIdStub should detect metadata only holding an infinite version ID: %s',
        (_desc, md, expected) => {
            expect(isInfiniteVersionIdStub(md)).toBe(expected);
        },
    );

    test('isInfiniteVersionIdStub should match the infinite version ID generated by arsenal', () => {
        expect(isInfiniteVersionIdStub({ versionId: getInfVid('RG001'), isNull: true })).toBe(true);
    });

    test('isTruncatedJSONError should not match an error without position', () => {
        expect(isTruncatedJSONError(new SyntaxError('Unexpected token \'x\', "x" is not valid JSON'), 'x')).toBe(false);
    });
});
