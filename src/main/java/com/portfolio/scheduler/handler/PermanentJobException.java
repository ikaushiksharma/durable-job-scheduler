package com.portfolio.scheduler.handler;

/**
 * A failure that retrying cannot fix.
 *
 * <p>The distinction between transient and permanent failure is one of the highest-value decisions a
 * queue makes:
 *
 * <table border="1">
 *   <caption>Failure classification</caption>
 *   <tr><th>Failure</th><th>Class</th><th>Why</th></tr>
 *   <tr><td>Connection refused</td><td>transient</td><td>The service may come back</td></tr>
 *   <tr><td>HTTP 503</td><td>transient</td><td>Explicitly temporary</td></tr>
 *   <tr><td>Timeout</td><td>transient</td><td>May succeed when load drops</td></tr>
 *   <tr><td>Malformed payload</td><td><b>permanent</b></td><td>The bytes will never change</td></tr>
 *   <tr><td>HTTP 400 / 422</td><td><b>permanent</b></td><td>The request is invalid, not the timing</td></tr>
 *   <tr><td>Referenced entity deleted</td><td><b>permanent</b></td><td>It is not coming back</td></tr>
 * </table>
 *
 * <p>Retrying a permanent failure is pure waste: it consumes worker capacity, delays real work, and
 * takes up to {@code maxAttempts * maxBackoff} to reach the dead-letter state it was always going to
 * reach. Failing fast puts the job in front of an operator immediately, which is the only thing that
 * can actually resolve it.
 */
public class PermanentJobException extends RuntimeException {

    public PermanentJobException(String message) {
        super(message);
    }

    public PermanentJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
