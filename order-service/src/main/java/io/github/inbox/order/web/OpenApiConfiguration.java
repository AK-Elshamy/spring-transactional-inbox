package io.github.inbox.order.web;

import io.swagger.v3.core.converter.ModelConverters;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;

import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springdoc.core.customizers.OperationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.info.BuildProperties;

import java.util.Map;

/**
 * Documents every {@code 4xx} response as a {@link Problem} in {@code application/problem+json}, replacing the
 * success body springdoc infers from the return type of the method.
 */
@Configuration(proxyBeanMethods = false)
public class OpenApiConfiguration {

    private static final String PROBLEM_JSON = org.springframework.http.MediaType.APPLICATION_PROBLEM_JSON_VALUE;
    private static final String PROBLEM_REF = "#/components/schemas/Problem";
    private static final String DEFAULT_VERSION = "unknown";

    @Bean
    public OperationCustomizer problemResponsesCustomizer() {
        return (operation, handlerMethod) -> {
            if (operation.getResponses() != null) {
                operation.getResponses().forEach((code, response) -> {
                    if (code.startsWith("4")) {
                        documentAsProblem(response);
                    }
                });
            }
            return operation;
        };
    }

    @Bean
    public OpenApiCustomizer problemSchemaCustomizer() {
        return openApi -> {
            Map<String, Schema> schemas = ModelConverters.getInstance(true).readAll(Problem.class);
            schemas.forEach((name, schema) -> openApi.getComponents().addSchemas(name, schema));
        };
    }

    private static void documentAsProblem(ApiResponse response) {
        response.setContent(new Content().addMediaType(
                PROBLEM_JSON,
                new MediaType().schema(new Schema<>().$ref(PROBLEM_REF))
        ));
    }

    @Bean
    public OpenAPI orderOpenAPI(ObjectProvider<BuildProperties> buildPropertiesProvider) {
        
        BuildProperties buildProperties = buildPropertiesProvider.getIfAvailable();
        String version = (buildProperties != null ? buildProperties.getVersion() : DEFAULT_VERSION);
        
        return new OpenAPI()
                .info(new Info()
                        .title("Orders API")
                        .description("Creates and cancels orders; every change is published as an order event.")
                        .version(version)
                        .license(new License()
                                .name("Apache 2.0")
                                .url("https://www.apache.org/licenses/LICENSE-2.0")));
    }
}
