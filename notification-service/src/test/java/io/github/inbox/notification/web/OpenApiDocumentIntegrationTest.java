package io.github.inbox.notification.web;

import io.github.inbox.notification.support.ApplicationIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
// a second context with live listeners would take events from the consumer group the flow tests rely on
@TestPropertySource(properties = "spring.kafka.listener.auto-startup=false")
class OpenApiDocumentIntegrationTest extends ApplicationIntegrationTest {

    private static final String GET_NOTIFICATIONS = "$.paths['/api/v1/notifications'].get.responses";

    private final MockMvc mockMvc;

    OpenApiDocumentIntegrationTest(MockMvc mockMvc) {
        this.mockMvc = mockMvc;
    }

    @Test
    @DisplayName("IT api-docs when validation fails should document the 400 body as a problem")
    void apiDocs_whenValidationFails_shouldDocumentProblem() throws Exception {
        // when / then
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath(GET_NOTIFICATIONS + "['400'].content['application/problem+json'].schema.$ref")
                        .value("#/components/schemas/Problem"))
                .andExpect(jsonPath(GET_NOTIFICATIONS + "['200'].content['*/*'].schema.type")
                        .value("array"))
                .andExpect(jsonPath(GET_NOTIFICATIONS + "['200'].content['*/*'].schema.items.$ref")
                        .value("#/components/schemas/NotificationResponse"));
    }
}
