package com.yeskela.kafkadlq.core.sender;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AsyncDlqSenderTest {

    @Mock
    private KafkaTemplate<byte[], byte[]> kafkaTemplate;

    @Captor
    private ArgumentCaptor<ProducerRecord<byte[], byte[]>> recordCaptor;

    private AsyncDlqSender asyncDlqSender;

    @BeforeEach
    void setUp() {
        asyncDlqSender = new AsyncDlqSender(kafkaTemplate, "test-dlq-topic");
    }

    @Test
    void send_ShouldReturnCompletableFuture() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("test-dlq-topic", 0),
                123L, 0, 0L, 0, 0
        );
        SendResult<byte[], byte[]> sendResult = new SendResult<>(null, metadata);
        CompletableFuture<SendResult<byte[], byte[]>> future = CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<Void> result = asyncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).succeedsWithin(1, TimeUnit.SECONDS);
    }

    @Test
    void send_ShouldCompleteSuccessfully() throws Exception {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("test-dlq-topic", 1),
                123L, 456, 789L, 10, 20
        );
        SendResult<byte[], byte[]> sendResult = new SendResult<>(null, metadata);
        CompletableFuture<SendResult<byte[], byte[]>> future = CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<Void> result = asyncDlqSender.send(key, value, headers);

        // Then
        result.get(); // Should not throw
        assertThat(result).isCompleted();

        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<byte[], byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.topic()).isEqualTo("test-dlq-topic");
    }

    @Test
    void send_ShouldReturnFailedFutureWhenKafkaFails() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        CompletableFuture<SendResult<byte[], byte[]>> future =
                CompletableFuture.failedFuture(new RuntimeException("Async send failed"));

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<Void> result = asyncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).isCompletedExceptionally();

        // Verify that result.get() throws an exception
        assertThatThrownBy(() -> result.get())
                .isInstanceOf(Exception.class)
                .hasMessageContaining("Async send failed");
    }

    @Test
    void send_ShouldPropagateHeaders() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();
        headers.add("custom-header", "header-value".getBytes());

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("test-dlq-topic", 0),
                0L, 0, 0L, 0, 0
        );
        SendResult<byte[], byte[]> sendResult = new SendResult<>(null, metadata);
        CompletableFuture<SendResult<byte[], byte[]>> future = CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        asyncDlqSender.send(key, value, headers);

        // Then
        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<byte[], byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.headers().lastHeader("custom-header").value())
                .isEqualTo("header-value".getBytes());
    }

    @Test
    void send_ShouldHandleDelayedCompletion() throws Exception {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        CompletableFuture<SendResult<byte[], byte[]>> delayedFuture = new CompletableFuture<>();

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(delayedFuture);

        // When
        CompletableFuture<Void> result = asyncDlqSender.send(key, value, headers);

        // Then - initially not completed
        assertThat(result).isNotDone();

        // Complete the future
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("test-dlq-topic", 0),
                0L, 0, 0L, 0, 0
        );
        delayedFuture.complete(new SendResult<>(null, metadata));

        // Now should complete
        assertThat(result).succeedsWithin(1, TimeUnit.SECONDS);
    }

    @Test
    void send_ShouldHandleNullValues() {
        // Given
        byte[] key = null;
        byte[] value = null;
        RecordHeaders headers = new RecordHeaders();

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("test-dlq-topic", 0),
                0L, 0, 0L, 0, 0
        );
        SendResult<byte[], byte[]> sendResult = new SendResult<>(null, metadata);
        CompletableFuture<SendResult<byte[], byte[]>> future = CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<Void> result = asyncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).isCompleted();
    }
}