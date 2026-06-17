package net.rafaelinfante.eventstreaming.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.time.Duration;
import java.util.Map;

@Configuration
class KafkaTopicsConfig {

    private static final int PARTITIONS = 3;
    private static final short REPLICAS = 1;

    @Bean
    NewTopic orderEvents() {
        // The event log must keep history, so retention is generous and compaction is off.
        return TopicBuilder.name(Topics.ORDER_EVENTS)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(Duration.ofDays(30).toMillis()))
                .build();
    }

    @Bean
    NewTopic orderEventsDlt() {
        return TopicBuilder.name(Topics.ORDER_EVENTS_DLT)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    @Bean
    NewTopic products() {
        // Catalog is reference data: compact so the topic holds the latest row per product.
        return TopicBuilder.name(Topics.PRODUCTS)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .configs(Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT))
                .build();
    }

    @Bean
    NewTopic inventoryEvents() {
        return TopicBuilder.name(Topics.INVENTORY_EVENTS)
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }
}
