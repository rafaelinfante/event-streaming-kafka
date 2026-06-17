package net.rafaelinfante.eventstreaming.config;

import net.rafaelinfante.eventstreaming.inventory.UnknownProductException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
class KafkaConsumerConfig {

    /**
     * Shared listener error handling. Transient failures retry twice with a short backoff; a record
     * that still fails — or fails with a known non-retryable fault such as an unknown product — is
     * published to {@code <topic>.DLT} (keeping its partition) and the offset moves on.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
        handler.addNotRetryableExceptions(UnknownProductException.class);
        return handler;
    }
}
