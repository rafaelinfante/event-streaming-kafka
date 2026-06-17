package net.rafaelinfante.eventstreaming.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class OpenApiConfig {

    @Bean
    OpenAPI apiInfo() {
        return new OpenAPI().info(new Info()
                .title("Event Streaming on Kafka")
                .description("Event-sourced orders with a CQRS read model on Kafka Streams")
                .version("0.1.0")
                .license(new License().name("MIT")));
    }
}
