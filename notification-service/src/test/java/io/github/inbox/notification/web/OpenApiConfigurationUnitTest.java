package io.github.inbox.notification.web;

import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springdoc.core.customizers.OperationCustomizer;
import org.springframework.http.MediaType;

import static org.assertj.core.api.Assertions.assertThat;

class OpenApiConfigurationUnitTest {

    private final OperationCustomizer customizer = new OpenApiConfiguration().problemResponsesCustomizer();

    @Test
    @DisplayName("UT problemResponsesCustomizer() when operation has no responses should leave it unchanged")
    void problemResponsesCustomizer_whenOperationHasNoResponses_shouldLeaveUnchanged() {
        // given
        Operation operation = new Operation();

        // when
        Operation result = customizer.customize(operation, null);

        // then
        assertThat(result.getResponses()).isNull();
    }

    @Test
    @DisplayName("UT problemResponsesCustomizer() when operation has 2xx and 4xx should document only 4xx as Problem")
    void problemResponsesCustomizer_whenOperationHas2xxAnd4xx_shouldDocumentOnly4xxAsProblem() {
        // given
        ApiResponse ok = new ApiResponse().description("OK");
        ApiResponse badRequest = new ApiResponse().description("Bad Request");
        Operation operation = new Operation().responses(new ApiResponses()
                .addApiResponse("200", ok)
                .addApiResponse("400", badRequest));

        // when
        customizer.customize(operation, null);

        // then
        assertThat(ok.getContent()).isNull();
        assertThat(badRequest.getContent())
                .containsKey(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        assertThat(badRequest.getContent()
                .get(MediaType.APPLICATION_PROBLEM_JSON_VALUE)
                .getSchema()
                .get$ref())
                .isEqualTo("#/components/schemas/Problem");
    }
}
