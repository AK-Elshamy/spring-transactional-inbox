package io.github.inbox.order.admin;

import io.github.inbox.order.events.PublishedEventNotFoundException;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Clock;

@RestControllerAdvice(basePackageClasses = EventReplayController.class)
@Order(Ordered.LOWEST_PRECEDENCE - 1)
public class EventReplayExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(EventReplayExceptionHandler.class);

    private final Clock clock;

    public EventReplayExceptionHandler(Clock clock) {
        this.clock = clock;
    }

    @ExceptionHandler(PublishedEventNotFoundException.class)
    public ProblemDetail handlePublishedEventNotFoundException(PublishedEventNotFoundException exception,
                                                               HttpServletRequest request) {
        log.debug("{} on {}", exception.getClass().getSimpleName(), request.getRequestURI());
        return EventReplayProblems.publishedEventNotFound(exception.getMessage(), exception.getEventIds(),
                request.getRequestURI(), clock.instant());
    }
}
