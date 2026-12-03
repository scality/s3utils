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

module.exports = AbortedError;
