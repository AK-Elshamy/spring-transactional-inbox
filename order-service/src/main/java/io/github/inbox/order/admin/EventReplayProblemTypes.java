package io.github.inbox.order.admin;

import io.github.inbox.order.web.ProblemTypes;

import java.net.URI;

/**
 * Types of the failures of the event replay API; public contract like {@link ProblemTypes}.
 */
public final class EventReplayProblemTypes {

    public static final URI PUBLISHED_EVENT_NOT_FOUND = URI.create(ProblemTypes.BASE + "published-event-not-found");

    private EventReplayProblemTypes() {
    }
}
