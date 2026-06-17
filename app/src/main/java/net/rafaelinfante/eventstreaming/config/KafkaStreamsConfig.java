package net.rafaelinfante.eventstreaming.config;

import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

@Configuration
class KafkaStreamsConfig {

    /**
     * A processing error replaces the failed stream thread instead of taking the whole client down,
     * so one bad record never silently stops the read models. Deserialization poison is handled
     * separately by the configured deserialization-exception handler.
     */
    @Bean
    StreamsBuilderFactoryBeanConfigurer streamsUncaughtExceptionHandler() {
        return factoryBean -> factoryBean.setStreamsUncaughtExceptionHandler(
                throwable -> StreamThreadExceptionResponse.REPLACE_THREAD);
    }
}
