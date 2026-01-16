package com.yeskela.kafkadlq.core.sender;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class AbstractDlqSenderTest {

    private KafkaTemplate<byte[], byte[]> kafkaTemplate;
    private TestDlqSender testSender;

    // Тестовый класс для тестирования абстрактного класса
    private static class TestDlqSender extends AbstractDlqSender {
        public TestDlqSender(KafkaTemplate<byte[], byte[]> kafkaTemplate, String dlqTopic) {
            super(kafkaTemplate, dlqTopic);
        }

        @Override
        public CompletableFuture<Void> send(byte[] key, byte[] value, Headers headers) {
            // Простая реализация для тестирования - просто возвращаем completed future
            return CompletableFuture.completedFuture(null);
        }
    }

    @BeforeEach
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        testSender = new TestDlqSender(kafkaTemplate, "test-dlq-topic");
    }

    @Test
    void buildRecord_ShouldCreateRecordWithCorrectTopic() {
        // Given
        byte[] key = "test-key".getBytes();
        byte[] value = "test-value".getBytes();

        // When
        ProducerRecord<byte[], byte[]> record = testSender.buildRecord(key, value, null);

        // Then
        assertThat(record.topic()).isEqualTo("test-dlq-topic");
        assertThat(record.key()).isEqualTo(key);
        assertThat(record.value()).isEqualTo(value);
    }

    @Test
    void buildRecord_ShouldCopyHeaders() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();
        headers.add(new RecordHeader("header1", "value1".getBytes()));
        headers.add(new RecordHeader("header2", "value2".getBytes()));

        // When
        ProducerRecord<byte[], byte[]> record = testSender.buildRecord(key, value, headers);

        // Then
        assertThat(record.headers()).hasSize(2);
        assertThat(record.headers().lastHeader("header1").value())
                .isEqualTo("value1".getBytes());
        assertThat(record.headers().lastHeader("header2").value())
                .isEqualTo("value2".getBytes());
    }

    @Test
    void buildRecord_ShouldHandleNullHeaders() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();

        // When
        ProducerRecord<byte[], byte[]> record = testSender.buildRecord(key, value, null);

        // Then
        assertThat(record.headers()).isEmpty();
    }

    @Test
    void buildRecord_ShouldHandleNullKeyAndValue() {
        // Given
        byte[] key = null;
        byte[] value = null;

        // When
        ProducerRecord<byte[], byte[]> record = testSender.buildRecord(key, value, new RecordHeaders());

        // Then
        assertThat(record.key()).isNull();
        assertThat(record.value()).isNull();
    }

    @Test
    void buildRecord_ShouldNotModifyOriginalHeaders() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders originalHeaders = new RecordHeaders();
        originalHeaders.add(new RecordHeader("original", "original-value".getBytes()));

        // When
        ProducerRecord<byte[], byte[]> record = testSender.buildRecord(key, value, originalHeaders);

        // Then - оригинальные заголовки не должны быть изменены
        assertThat(originalHeaders).hasSize(1);
        assertThat(record.headers()).hasSize(1);
        // Это разные объекты
        assertThat(record.headers()).isNotSameAs(originalHeaders);
    }

    @Test
    void sendMethod_ShouldBeCallable() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        // When
        CompletableFuture<Void> result = testSender.send(key, value, headers);

        // Then
        assertThat(result).isCompleted();
    }
}