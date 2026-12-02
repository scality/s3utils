/* eslint-disable no-console */
const os = require('os');

const { Logger } = require('werelogs');

const { MetadataScanner, UsageError, AbortedError } = require('./MetadataScan/MetadataScanner');
const { getConfig, OPTIONS_USAGE } = require('./MetadataScan/getConfig');
const { isHelpRequested } = require('./utils/parseOptions');

const USAGE = `
metadataScan.js

This script scans the metadata of objects in S3 buckets, and verifies
that:

1. sproxyd keys are unique across versions of the same object
2. object metadata is not an empty JSON object '{}'

It can help to identify objects affected by one of S3C-2731, S3C-3778
(1) or S3C-5987 (2).

With --check-missing-sproxyd-keys, it also verifies that all sproxyd
keys referenced by objects exist on the RING, which can help to
identify objects affected by the S3C-1959 bug.

The script can also be used to generate block digests from the listing
results as seen by the leader, for the purpose of finding
discrepancies between raft members, that can be caused by bugs like
S3C-5739.

Usage:
    node metadataScan.js [OPTIONS]

Each option can be set either as a command-line long option, or as an
equivalent environment variable: the command line takes precedence.
Boolean options are set on the command line with --option or
--no-option, and as environment variables with 1, true or yes, or 0,
false or no.

One of --buckets, --raft-sessions or --keys-from-stdin is mandatory.

Options:
${OPTIONS_USAGE}

Backward compatibility with the legacy script name:
  When invoked as "verifyBucketSproxydKeys.js", the check for missing
  sproxyd keys is enabled by default, and can be disabled by setting the
  NO_MISSING_KEY_CHECK environment variable to 1, true or yes.
`;

/**
 * Get the process exit code reflecting the scan results
 *
 * @param {object} scanStatus - scan status counters
 * @return {number} - 0 if no issue was found, otherwise an exit code
 * specific to the first kind of issue found, in order of precedence:
 * 101 (missing sproxyd keys), 102 (duplicate sproxyd keys), 104
 * (empty metadata), 105 (broken metadata), 103 (other errors)
 */
function getExitCode(scanStatus) {
    if (scanStatus.objectsWithMissingKeys) {
        return 101;
    }
    if (scanStatus.objectsWithDupKeys) {
        return 102;
    }
    if (scanStatus.objectsWithEmptyMetadata) {
        return 104;
    }
    if (scanStatus.objectsWithBrokenMetadata) {
        return 105;
    }
    if (scanStatus.objectsErrors) {
        return 103;
    }
    return 0;
}


/**
 * Scan the metadata of objects, see USAGE for details
 *
 * @param {object} params - parameters
 * @param {string[]} [params.argv] - command-line arguments,
 * including the node executable and script path (e.g. process.argv)
 * @param {object} [params.env] - environment variables
 * (e.g. process.env)
 * @param {AbortSignal} [params.signal] - signal to stop the scan:
 * when aborted, the scan logs its last status and the returned
 * promise is rejected with the abort reason once the scan has
 * stopped
 * @param {stream.Readable} [params.stdin] - input stream of objects
 * to scan with the "keysFromStdin" option, defaults to process.stdin
 * @param {werelogs.Logger} [params.logger] - logger, defaults to a
 * "s3utils:metadataScan" logger
 * @return {Promise<object>} - resolves with { status, exitCode }
 * when the scan completes, where "status" holds the scan counters
 * and "exitCode" is the process exit code reflecting the scan
 * results (see getExitCode()); rejects with a UsageError on invalid
 * options, or with another error if the scan could not complete
 */
function metadataScan({
    argv = [],
    env = {},
    signal,
    stdin = process.stdin,
    logger = new Logger('s3utils:metadataScan'),
} = {}) {
    return new Promise((resolve, reject) => {
        if (signal && signal.aborted) {
            return reject(signal.reason);
        }
        let config;
        try {
            config = getConfig({ env, argv });
        } catch (err) {
            return reject(new UsageError(err.message));
        }
        let scanner;
        try {
            scanner = new MetadataScanner(config, { log: logger, stdin, signal });
        } catch (err) {
            logger.error('error initializing scan', {
                error: { message: err.message },
            });
            return reject(err);
        }
        return scanner.run((err, status) => {
            if (err instanceof AbortedError) {
                return reject(signal.reason);
            }
            if (err) {
                return reject(err);
            }
            return resolve({ status, exitCode: getExitCode(status) });
        });
    });
}

// Run the scan and wire up signal handlers only when this file is launched
// as a CLI. Skip both when a test requires the file as a module — otherwise
// the SIGINT / SIGTERM handlers would register against the Jest worker
// process and silently exit it on signal (which would mask CI timeouts as
// passing runs).
if (require.main === module) {
    if (isHelpRequested(process.argv.slice(2))) {
        console.log(USAGE);
        process.exit(0);
    }
    const abortController = new AbortController();
    for (const signal of ['SIGINT', 'SIGHUP', 'SIGQUIT', 'SIGTERM']) {
        process.on(signal, () => {
            // abort listeners run synchronously, so the last status
            // is logged before exiting
            abortController.abort(new AbortedError(`interrupted by signal ${signal}`));
            // shell convention, to tell an interrupted scan from a
            // completed one (0 or 101-105) and from a failed one (1)
            process.exit(128 + os.constants.signals[signal]);
        });
    }
    metadataScan({
        argv: process.argv,
        env: process.env,
        signal: abortController.signal,
    }).then(
        ({ exitCode }) => process.exit(exitCode),
        err => {
            if (err instanceof UsageError) {
                console.error(`ERROR: ${err.message}`);
                console.error(USAGE);
            }
            process.exit(1);
        },
    );
}

module.exports = {
    metadataScan,
    MetadataScanner,
    UsageError,
    AbortedError,
    getExitCode,
};
