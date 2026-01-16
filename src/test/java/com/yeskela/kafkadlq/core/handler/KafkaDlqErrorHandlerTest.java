package com.yeskela.kafkadlq.core.handler;

import com.yeskela.kafkadlq.core.retry.DlqRetryService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaDlqErrorHandlerTest {

    @Mock
    private DlqRetryService retryService;

    @Mock
    private Consumer<?, ?> consumer;

    @Mock
    private MessageListenerContainer container;

    @Captor
    private ArgumentCaptor<ConsumerRecord<?, ?>> recordCaptor;

    @Captor
    private ArgumentCaptor<Exception> exceptionCaptor;

    private KafkaDlqErrorHandler errorHandler;

    @BeforeEach
    void setUp() {
        errorHandler = new KafkaDlqErrorHandler(retryService);
    }

    @Test
    void handleOne_ShouldCallRetryServiceAndReturnTrue() {
        // Given
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "test-topic", 0, 123L, "key", "value"
        );
        Exception exception = new RuntimeException("Listener error");

        // When
        boolean result = errorHandler.handleOne(exception, record, consumer, container);

        // Then
        assertThat(result).isTrue();
        verify(retryService).retry(recordCaptor.capture(), exceptionCaptor.capture());

        assertThat(recordCaptor.getValue()).isSameAs(record);
        assertThat(exceptionCaptor.getValue()).isSameAs(exception);
    }

    @Test
    void handleBatch_ShouldProcessAllRecords() {
        // Given
        ConsumerRecord<String, String> record1 = new ConsumerRecord<>("test-topic", 0, 123L, "key1", "value1");
        ConsumerRecord<String, String> record2 = new ConsumerRecord<>("test-topic", 0, 124L, "key2", "value2");

        ConsumerRecords<String, String> records = new ConsumerRecords<>(
                Collections.singletonMap(
                        new TopicPartition("test-topic", 0),
                        Arrays.asList(record1, record2)
                )
        );

        Exception exception = new RuntimeException("Batch processing error");

        // When
        errorHandler.handleBatch(exception, records, consumer, container, () -> {});

        // Then
        verify(retryService, times(2)).retry(recordCaptor.capture(), eq(exception));

        var capturedRecords = recordCaptor.getAllValues();
        assertThat(capturedRecords).containsExactly(record1, record2);
    }

    @Test
    void handleBatch_ShouldHandleEmptyRecords() {
        // Given
        ConsumerRecords<String, String> records = new ConsumerRecords<>(Collections.emptyMap());
        Exception exception = new RuntimeException("No records error");

        // When
        errorHandler.handleBatch(exception, records, consumer, container, () -> {});

        // Then
        verify(retryService, never()).retry(any(), any());
    }

    @Test
    void handleOtherException_ShouldLogError() {
        // Given
        Exception exception = new RuntimeException("Container error");

        // When
        errorHandler.handleOtherException(exception, consumer, container, false);

        // Then
        // Should not throw exception, just log
        verify(retryService, never()).retry(any(), any());
    }

    @Test
    void handleOtherException_ShouldHandleBatchListenerFlag() {
        // Given
        Exception exception = new RuntimeException("Container error");

        // When - test with batchListener = true
        errorHandler.handleOtherException(exception, consumer, container, true);

        // Then - should not throw
        verify(retryService, never()).retry(any(), any());
    }

    @Test
    void handleOne_ShouldHandleDifferentRecordTypes() {
        // Given
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(
                "test-topic", 0, 123L, "key".getBytes(), "value".getBytes()
        );
        Exception exception = new RuntimeException("Listener error");

        // When
        boolean result = errorHandler.handleOne(exception, record, consumer, container);

        // Then
        assertThat(result).isTrue();
        verify(retryService).retry(eq(record), eq(exception));
    }
}