package io.github.inbox.order.admin;

import io.github.inbox.order.events.EventReplayFailedException;
import io.github.inbox.order.events.EventReplayer;
import io.github.inbox.order.events.PublishedEventNotFoundException;
import io.github.inbox.order.events.ReplayedEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestConstructor;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventReplayController.class)
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class EventReplayControllerIntegrationTest {

    private static final Instant NOW = Instant.parse("2026-11-27T10:00:00Z");
    private static final String URL = "/api/v1/admin/event-replays";
    private static final String ERRORS = "https://github.com/dmitriy-iliyov/spring-transactional-inbox/errors/";
    private static final UUID CREATED_ID = UUID.fromString("0195f0a0-0000-7000-8000-000000000001");
    private static final UUID UNKNOWN_ID = UUID.fromString("0195f0a0-0000-7000-8000-0000000000ff");

    @MockitoBean
    private EventReplayer replayer;

    private final MockMvc mockMvc;

    EventReplayControllerIntegrationTest(MockMvc mockMvc) {
        this.mockMvc = mockMvc;
    }

    @Test
    @DisplayName("IT replay() when every id is known should answer 200 with the id, type and topic of each event")
    void replay_whenEveryIdIsKnown_shouldAnswerOkWithReplayedEvents() throws Exception {
        // given
        when(replayer.replay(List.of(CREATED_ID)))
                .thenReturn(List.of(new ReplayedEvent(CREATED_ID, "order-created", "orders.events")));

        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(body(CREATED_ID)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].eventId").value(CREATED_ID.toString()))
                .andExpect(jsonPath("$[0].eventType").value("order-created"))
                .andExpect(jsonPath("$[0].topic").value("orders.events"));
    }

    @Test
    @DisplayName("IT replay() when an id is unknown should answer 404 naming the missing ids")
    void replay_whenIdIsUnknown_shouldAnswerPublishedEventNotFound() throws Exception {
        // given
        when(replayer.replay(any())).thenThrow(new PublishedEventNotFoundException(List.of(UNKNOWN_ID)));

        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(body(CREATED_ID, UNKNOWN_ID)))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.type").value(ERRORS + "published-event-not-found"))
                .andExpect(jsonPath("$.title").value("Published event not found"))
                .andExpect(jsonPath("$.detail").value("Published events not found: " + UNKNOWN_ID))
                .andExpect(jsonPath("$.eventIds", hasSize(1)))
                .andExpect(jsonPath("$.eventIds[0]").value(UNKNOWN_ID.toString()))
                .andExpect(jsonPath("$.instance").value(URL))
                .andExpect(jsonPath("$.path").value(URL))
                .andExpect(jsonPath("$.timestamp").value(NOW.toString()));
    }

    @Test
    @DisplayName("IT replay() when no ids are given should answer 400 naming eventIds")
    void replay_whenNoIds_shouldAnswerValidationProblem() throws Exception {
        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content("{\"eventIds\": []}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value(ERRORS + "validation-failed"))
                .andExpect(jsonPath("$.errors", hasSize(1)))
                .andExpect(jsonPath("$.errors[0].field").value("eventIds"))
                .andExpect(jsonPath("$.errors[0].message").value("eventIds must not be empty"));
        verifyNoInteractions(replayer);
    }

    @Test
    @DisplayName("IT replay() when eventIds is missing should answer 400 naming eventIds")
    void replay_whenEventIdsMissing_shouldAnswerValidationProblem() throws Exception {
        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("eventIds"))
                .andExpect(jsonPath("$.errors[0].message").value("eventIds must not be empty"));
        verifyNoInteractions(replayer);
    }

    @Test
    @DisplayName("IT replay() when more than 100 ids are given should answer 400 naming eventIds")
    void replay_whenTooManyIds_shouldAnswerValidationProblem() throws Exception {
        // given
        UUID[] ids = IntStream.range(0, 101)
                .mapToObj(i -> UUID.fromString("0195f0a0-0000-7000-8000-%012d".formatted(i)))
                .toArray(UUID[]::new);

        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(body(ids)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("eventIds"))
                .andExpect(jsonPath("$.errors[0].message").value("eventIds must contain at most 100 ids"));
        verifyNoInteractions(replayer);
    }

    @Test
    @DisplayName("IT replay() when an id is null should answer 400 naming that element")
    void replay_whenIdIsNull_shouldAnswerValidationProblem() throws Exception {
        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventIds\": [\"%s\", null]}".formatted(CREATED_ID)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("eventIds[1]"))
                .andExpect(jsonPath("$.errors[0].message").value("eventIds must not contain null"));
        verifyNoInteractions(replayer);
    }

    @Test
    @DisplayName("IT replay() when an id is not a uuid should answer 400 without reaching the replayer")
    void replay_whenIdIsNotUuid_shouldAnswerBadRequest() throws Exception {
        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content("{\"eventIds\": [\"order-7\"]}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(replayer);
    }

    @Test
    @DisplayName("IT replay() when the broker fails should answer 500 without the cause in the body")
    void replay_whenBrokerFails_shouldAnswerInternalError() throws Exception {
        // given
        when(replayer.replay(any())).thenThrow(
                new EventReplayFailedException("The broker refused a replayed event", new IllegalStateException("x")));

        // when / then
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(body(CREATED_ID)))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.type").value(ERRORS + "internal-error"))
                .andExpect(jsonPath("$.detail").value("The operation could not be completed"));
    }

    private static String body(UUID... ids) {
        return "{\"eventIds\": [%s]}".formatted(Arrays.stream(ids)
                .map(id -> "\"" + id + "\"")
                .collect(Collectors.joining(", ")));
    }

    @TestConfiguration
    static class FixedClock {

        @Bean
        Clock clock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }
    }
}
