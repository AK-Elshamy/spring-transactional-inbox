package io.github.inbox.order.admin;

import io.github.inbox.order.web.Problems;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

final class EventReplayProblems {

    private EventReplayProblems() {
    }

    static ProblemDetail publishedEventNotFound(String detail,
                                                List<UUID> eventIds,
                                                String instance,
                                                Instant timestamp) {
        ProblemDetail problem = Problems.problem(HttpStatus.NOT_FOUND,
                EventReplayProblemTypes.PUBLISHED_EVENT_NOT_FOUND, "Published event not found", detail, instance,
                timestamp);
        problem.setProperty("eventIds", eventIds);
        return problem;
    }
}
