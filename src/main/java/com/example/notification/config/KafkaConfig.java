package com.example.notification.config;

import com.example.notification.model.DeliveryJob;
import com.example.notification.model.NotificationEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka configuration for producers and consumers.
 *
 * TWO CONSUMER FACTORIES:
 * We need two because different topics carry different message types:
 * - notificationEventListenerFactory: for the inbound "notifications" topic
 *   (messages are NotificationEvent objects, published by upstream services)
 * - deliveryJobListenerFactory: for the channel delivery topics
 *   (messages are DeliveryJob objects, published by the fanout engine)
 *
 * MANUAL ACKNOWLEDGMENT (ContainerProperties.AckMode.MANUAL):
 * This is the most important Kafka configuration decision in the system.
 *
 * With AUTO_COMMIT (default — DON'T USE):
 *   Message delivered → Kafka marks it consumed (even if processing fails)
 *   Application crashes → message is lost forever
 *
 * With MANUAL:
 *   Message delivered → Process it → THEN tell Kafka it's consumed
 *   Application crashes → Kafka redelivers → idempotency check prevents duplicate sends
 *
 * TOPIC CONFIGURATION:
 * Topics are auto-created by Spring Kafka if they don't exist.
 * In production, pre-create topics with Terraform/Ansible and set:
 * - partitions: controls parallelism (more partitions = more consumer threads)
 * - replicationFactor: 3 for production (survives 2 broker failures)
 * - retention.ms: how long to keep messages (e.g., 7 days)
 */
@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${notification.topics.inbound}")
    private String inboundTopic;

    @Value("${notification.topics.email}")
    private String emailTopic;

    @Value("${notification.topics.sms}")
    private String smsTopic;

    @Value("${notification.topics.push}")
    private String pushTopic;

    @Value("${notification.topics.inapp}")
    private String inappTopic;

    @Value("${notification.topics.dlq}")
    private String dlqTopic;

    // =========================================================================
    // TOPIC DEFINITIONS
    // Spring Kafka creates these topics on startup if they don't exist.
    // =========================================================================

    @Bean
    public NewTopic inboundTopic() {
        return TopicBuilder.name(inboundTopic)
                .partitions(4)       // 4 partitions = up to 4 parallel fanout threads
                .replicas(1)         // 1 for local dev; use 3 in production
                .build();
    }

    @Bean
    public NewTopic emailDeliveryTopic() {
        return TopicBuilder.name(emailTopic)
                .partitions(6)       // More partitions = higher email throughput
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic smsDeliveryTopic() {
        return TopicBuilder.name(smsTopic)
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic pushDeliveryTopic() {
        return TopicBuilder.name(pushTopic)
                .partitions(8)       // Push is high volume (real-time requirement)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic inappDeliveryTopic() {
        return TopicBuilder.name(inappTopic)
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic dlqTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(2)
                // Longer retention for DLQ — messages here need human inspection.
                // In production add: .config("retention.ms", "604800000") // 7 days
                .replicas(1)
                .build();
    }

    // =========================================================================
    // PRODUCER CONFIGURATION
    // Used by the fanout engine to publish delivery jobs.
    // =========================================================================

    @Bean
    public ProducerFactory<String, DeliveryJob> deliveryJobProducerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Wait for all in-sync replicas to acknowledge — maximum durability.
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        // Retry up to 3 times on transient network errors.
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        // Enable idempotent producer — prevents duplicate messages on retries.
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, DeliveryJob> kafkaTemplate() {
        return new KafkaTemplate<>(deliveryJobProducerFactory());
    }

    // Also need a producer for NotificationEvent (used by upstream simulators/tests)
    @Bean
    public ProducerFactory<String, NotificationEvent> notificationEventProducerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, NotificationEvent> notificationEventKafkaTemplate() {
        return new KafkaTemplate<>(notificationEventProducerFactory());
    }

    // =========================================================================
    // CONSUMER FACTORY — NotificationEvent (Inbound events)
    // =========================================================================

    @Bean
    public ConsumerFactory<String, NotificationEvent> notificationEventConsumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // CRITICAL: Disable auto-commit for manual acknowledgment.
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(JsonDeserializer.TRUSTED_PACKAGES,
                "com.example.notification.model");
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE,
                NotificationEvent.class.getName());
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent>
    notificationEventListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(notificationEventConsumerFactory());
        // MANUAL ack mode — offset is committed only when we call acknowledgment.acknowledge()
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    // =========================================================================
    // CONSUMER FACTORY — DeliveryJob (Channel delivery queues)
    // =========================================================================

    @Bean
    public ConsumerFactory<String, DeliveryJob> deliveryJobConsumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(JsonDeserializer.TRUSTED_PACKAGES,
                "com.example.notification.model");
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE,
                DeliveryJob.class.getName());
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, DeliveryJob>
    kafkaListenerContainerFactory() {
        // Note: this is the DEFAULT factory name Spring looks for.
        // Our channel workers use @KafkaListener without specifying
        // containerFactory, so they get this one automatically.
        ConcurrentKafkaListenerContainerFactory<String, DeliveryJob> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(deliveryJobConsumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }
}
