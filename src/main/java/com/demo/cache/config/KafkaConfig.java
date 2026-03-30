package com.demo.cache.config;

import com.demo.cache.invalidation.CacheInvalidationEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.Map;

/**
 * Kafka configuration for event-driven cache invalidation.
 *
 * <p>Producer: publishes {@link CacheInvalidationEvent} as JSON.
 * Consumer: deserializes events and dispatches to invalidation handlers.
 *
 * <p>In production:
 * <ul>
 *   <li>Use SASL/SSL authentication</li>
 *   <li>Set {@code acks=all} and {@code min.insync.replicas=2} for durability</li>
 *   <li>Set {@code enable.idempotence=true} to prevent duplicate publishes</li>
 *   <li>Configure DLQ (Dead Letter Queue) topic for failed consumer messages</li>
 * </ul>
 */
@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, CacheInvalidationEvent> producerFactory() {
        return new DefaultKafkaProducerFactory<>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class,
            ProducerConfig.ACKS_CONFIG, "1",  // leader ack sufficient for demo
            ProducerConfig.RETRIES_CONFIG, 3
        ));
    }

    @Bean
    public KafkaTemplate<String, CacheInvalidationEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public ConsumerFactory<String, CacheInvalidationEvent> consumerFactory() {
        JsonDeserializer<CacheInvalidationEvent> deserializer =
            new JsonDeserializer<>(CacheInvalidationEvent.class, false);
        deserializer.addTrustedPackages("com.demo.cache.invalidation");

        return new DefaultKafkaConsumerFactory<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG,           "cache-invalidation-group",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,  "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false   // manual ack for reliability
            ),
            new StringDeserializer(),
            deserializer
        );
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, CacheInvalidationEvent>
    kafkaListenerContainerFactory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, CacheInvalidationEvent>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties()
            .setAckMode(org.springframework.kafka.listener.ContainerProperties.AckMode.RECORD);
        return factory;
    }
}
