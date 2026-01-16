//package com.yeskela.kafkadlq.integration;
//
//import com.yeskela.kafkadlq.config.DlqAutoConfiguration;
//import com.yeskela.kafkadlq.config.KafkaDlqProducerConfig;
//import com.yeskela.kafkadlq.core.handler.KafkaDlqErrorHandler;
//import com.yeskela.kafkadlq.properties.DlqProperties;
//import org.apache.kafka.clients.consumer.Consumer;
//import org.apache.kafka.clients.consumer.ConsumerRecord;
//import org.apache.kafka.clients.consumer.ConsumerRecords;
//import org.apache.kafka.clients.producer.ProducerRecord;
//import org.junit.jupiter.api.Test;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.boot.test.context.SpringBootTest;
//import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
//import org.springframework.kafka.core.DefaultKafkaProducerFactory;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.kafka.test.EmbeddedKafkaBroker;
//import org.springframework.kafka.test.context.EmbeddedKafka;
//import org.springframework.kafka.test.utils.KafkaTestUtils;
//import org.springframework.test.context.ActiveProfiles;
//
//import java.time.Duration;
//import java.util.Collections;
//
//import static org.assertj.core.api.Assertions.assertThat;
//import static org.awaitility.Awaitility.await;
//
//@SpringBootTest(classes = {
//        DlqAutoConfiguration.class,
//        KafkaDlqProducerConfig.class,
//        DlqProperties.class
//})
//@EmbeddedKafka(topics = {"test-topic", "dlq-topic"}, partitions = 1)
//@ActiveProfiles("test")
//class KafkaDlqIntegrationTest {
//
//    @Autowired
//    private EmbeddedKafkaBroker embeddedKafka;
//
//    @Autowired
//    private KafkaDlqErrorHandler errorHandler;
//
//    @Autowired
//    private DlqProperties dlqProperties;
//
//    @Test
//    void shouldSendToDlqWhenErrorOccurs() {
//        // Given
//        String originalTopic = "test-topic";
//        String dlqTopic = dlqProperties.getTopic();
//
//        // Create test consumer for DLQ topic
//        Consumer<String, String> dlqConsumer = createConsumer(dlqTopic);
//
//        // Create a test record
//        ConsumerRecord<String, String> record = new ConsumerRecord<>(
//                originalTopic, 0, 0L, "test-key", "test-value"
//        );
//
//        // When
//        // Simulate error handling
//        errorHandler.handleOne(
//                new RuntimeException("Processing failed"),
//                record,
//                null, // consumer
//                null  // container
//        );
//
//        // Then
//        await().atMost(Duration.ofSeconds(5))
//                .untilAsserted(() -> {
//                    ConsumerRecords<String, String> records =
//                            dlqConsumer.poll(Duration.ofMillis(100));
//                    assertThat(records.count()).isGreaterThan(0);
//
//                    ConsumerRecord<String, String> dlqRecord = records.iterator().next();
//                    assertThat(dlqRecord.key()).isEqualTo("test-key");
//                    assertThat(dlqRecord.value()).isEqualTo("test-value");
//
//                    // Verify headers
//                    assertThat(dlqRecord.headers().lastHeader("kafka_dlt-original-topic"))
//                            .isNotNull();
//                    assertThat(new String(dlqRecord.headers().lastHeader("kafka_dlt-original-topic").value()))
//                            .isEqualTo(originalTopic);
//                });
//
//        dlqConsumer.close();
//    }
//
//    @Test
//    void shouldSendToDlqWithHeaders() {
//        // Given
//        String dlqTopic = dlqProperties.getTopic();
//        Consumer<String, String> dlqConsumer = createConsumer(dlqTopic);
//
//        ConsumerRecord<String, String> record = new ConsumerRecord<>(
//                "test-topic", 1, 123L, "key", "value"
//        );
//        record.headers().add("custom-header", "header-value".getBytes());
//
//        Exception cause = new IllegalArgumentException("Validation failed");
//
//        // When
//        errorHandler.handleOne(cause, record, null, null);
//
//        // Then
//        await().atMost(Duration.ofSeconds(5))
//                .untilAsserted(() -> {
//                    ConsumerRecords<String, String> records =
//                            dlqConsumer.poll(Duration.ofMillis(100));
//                    assertThat(records.count()).isGreaterThan(0);
//
//                    ConsumerRecord<String, String> dlqRecord = records.iterator().next();
//
//                    // Original headers should be preserved
//                    assertThat(dlqRecord.headers().lastHeader("custom-header"))
//                            .isNotNull();
//                    assertThat(new String(dlqRecord.headers().lastHeader("custom-header").value()))
//                            .isEqualTo("header-value");
//
//                    // DLQ headers should be added
//                    assertThat(dlqRecord.headers().lastHeader("kafka_dlt-exception-fqcn"))
//                            .isNotNull();
//                    assertThat(new String(dlqRecord.headers().lastHeader("kafka_dlt-exception-fqcn").value()))
//                            .contains("IllegalArgumentException");
//                });
//
//        dlqConsumer.close();
//    }
//
//    private Consumer<String, String> createConsumer(String topic) {
//        DefaultKafkaConsumerFactory<String, String> consumerFactory =
//                new DefaultKafkaConsumerFactory<>(
//                        KafkaTestUtils.consumerProps("test-group", "true", embeddedKafka)
//                );
//
//        Consumer<String, String> consumer = consumerFactory.createConsumer();
//        consumer.subscribe(Collections.singletonList(topic));
//        return consumer;
//    }
//
//    private KafkaTemplate<String, String> createProducer() {
//        DefaultKafkaProducerFactory<String, String> producerFactory =
//                new DefaultKafkaProducerFactory<>(
//                        KafkaTestUtils.producerProps(embeddedKafka)
//                );
//        return new KafkaTemplate<>(producerFactory);
//    }
//}