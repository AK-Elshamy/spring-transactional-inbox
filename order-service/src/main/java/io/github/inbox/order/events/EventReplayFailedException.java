package io.github.inbox.order.events;

/**
 * The broker refused a replayed record or did not acknowledge it in time; some of the records may already be on the
 * topic.
 */
public class EventReplayFailedException extends RuntimeException {

    public EventReplayFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
