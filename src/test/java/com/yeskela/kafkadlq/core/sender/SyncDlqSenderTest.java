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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SyncDlqSenderTest {

    @Mock
    private KafkaTemplate<byte[], byte[]> kafkaTemplate;

    @Captor
    private ArgumentCaptor<ProducerRecord<byte[], byte[]>> recordCaptor;

    private SyncDlqSender syncDlqSender;

    @BeforeEach
    void setUp() {
        syncDlqSender = new SyncDlqSender(kafkaTemplate, "test-dlq-topic");
    }

    @Test
    void send_ShouldSuccessfullySendMessage() throws Exception {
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
        CompletableFuture<Void> result = syncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).isCompleted();
        result.get(); // Should not throw

        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<byte[], byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.topic()).isEqualTo("test-dlq-topic");
        assertThat(capturedRecord.key()).isEqualTo(key);
        assertThat(capturedRecord.value()).isEqualTo(value);
    }

    @Test
    void send_ShouldReturnFailedFutureWhenKafkaFails() {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        // Create a failed future
        CompletableFuture<SendResult<byte[], byte[]>> failedFuture =
                new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Kafka error"));

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        // When
        CompletableFuture<Void> result = syncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).isCompletedExceptionally();

        // Verify that result.get() throws an exception
        assertThatThrownBy(() -> result.get())
                .isInstanceOf(Exception.class)
                .hasMessageContaining("Kafka error");
    }

    @Test
    void send_ShouldHandleNullKeyAndValue() throws Exception {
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
        CompletableFuture<Void> result = syncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).isCompleted();
        result.get(); // Should not throw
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
        syncDlqSender.send(key, value, headers);

        // Then
        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<byte[], byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.headers().lastHeader("custom-header").value())
                .isEqualTo("header-value".getBytes());
    }

    @Test
    void send_ShouldCallGetOnFuture() throws Exception {
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("test-dlq-topic", 0),
                123L, 456, 789L, 10, 20
        );
        SendResult<byte[], byte[]> sendResult = new SendResult<>(null, metadata);

        // Create a mock future to verify that get() is called
        CompletableFuture<SendResult<byte[], byte[]>> future = mock(CompletableFuture.class);
        when(future.get()).thenReturn(sendResult);

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<Void> result = syncDlqSender.send(key, value, headers);

        // Then
        verify(future).get(); // Verify that get() was called (blocking call)
        assertThat(result).isCompleted();
    }

    @Test
    void send_ShouldHandleExceptionFromFutureGet() throws Exception{
        // Given
        byte[] key = "key".getBytes();
        byte[] value = "value".getBytes();
        RecordHeaders headers = new RecordHeaders();

        // Create a mock future that throws when get() is called
        CompletableFuture<SendResult<byte[], byte[]>> future = mock(CompletableFuture.class);
        when(future.get()).thenThrow(new RuntimeException("Future get failed"));

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<Void> result = syncDlqSender.send(key, value, headers);

        // Then
        assertThat(result).isCompletedExceptionally();

        // Verify that result.get() throws an exception
        assertThatThrownBy(() -> result.get())
                .isInstanceOf(Exception.class)
                .hasMessageContaining("Future get failed");
    }
}