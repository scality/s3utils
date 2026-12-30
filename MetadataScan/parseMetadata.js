/**
 * Tell whether a JSON.parse() error was raised because the input ends
 * before the JSON value is complete, as opposed to the input having an
 * unexpected character
 *
 * JSON.parse() errors have no structured position, so this relies on
 * the V8 error messages: either "Unexpected end of JSON input", or a
 * message reporting the error "at position N" where N is the input
 * length, e.g. "Unterminated string in JSON at position N".
 *
 * @param {Error} err - error thrown by JSON.parse(input)
 * @param {string} input - string given to JSON.parse()
 * @return {boolean} - true if the input is a truncated JSON value
 */
function isTruncatedJSONError(err, input) {
    if (err.message.startsWith('Unexpected end of JSON input')) {
        return true;
    }
    const positionMatch = / in JSON at position (\d+)/.exec(err.message);
    return positionMatch !== null && Number.parseInt(positionMatch[1], 10) >= input.length;
}

/**
 * Describe the type of a parsed JSON value, for error messages
 *
 * @param {*} value - parsed JSON value
 * @return {string} - "null", "an array" or "a <typeof value>"
 */
function describeJSONType(value) {
    if (value === null) {
        return 'null';
    }
    if (Array.isArray(value)) {
        return 'an array';
    }
    return `a ${typeof value}`;
}

/**
 * Parse an object metadata blob
 *
 * @param {string} value - metadata blob, as stored in the database
 * @return {object} - { md } with the parsed metadata if it is a JSON
 * object, otherwise { error, truncated } where "error" describes why
 * the blob is invalid (the JSON.parse() error if not valid JSON), and
 * "truncated" is true if the blob is a truncated JSON value (it is
 * valid JSON up to its end), see isTruncatedJSONError()
 */
function parseMetadata(value) {
    let md;
    try {
        md = JSON.parse(value);
    } catch (error) {
        return { error, truncated: isTruncatedJSONError(error, value) };
    }
    if (md === null || typeof md !== 'object' || Array.isArray(md)) {
        return {
            error: new Error(`metadata is ${describeJSONType(md)}, not a JSON object`),
            truncated: false,
        };
    }
    return { md };
}

/**
 * Tell whether a metadata blob has whitespace after its JSON value
 *
 * JSON.parse() accepts it, but Metadata does not. It can be added by
 * a manual edit of the metadata, e.g. as a trailing newline.
 *
 * @param {string} value - metadata blob, as stored in the database
 * @return {boolean} - true if the blob ends with a JSON whitespace
 * character (space, tab, newline or carriage return)
 */
function hasTrailingWhitespace(value) {
    return /[ \t\n\r]$/.test(value);
}

module.exports = {
    isTruncatedJSONError,
    parseMetadata,
    hasTrailingWhitespace,
};
