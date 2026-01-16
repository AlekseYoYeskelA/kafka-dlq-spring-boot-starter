package com.yeskela.kafkadlq.core.headers;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(MockitoExtension.class)
class DlqHeadersTest {

    @Test
    void addStandardHeaders_ShouldAddAllHeaders() {
        // Given
        RecordHeaders headers = new RecordHeaders();
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "original-topic",
                1,
                12345L,
                "key",
                "value"
        );
        Throwable exception = new RuntimeException("Test exception");
        int attempt = 2;

        // When
        DlqHeaders.addStandardHeaders(headers, record, exception, attempt);

        // Then
        assertThat(headers.lastHeader(DlqHeadersNames.ORIGINAL_TOPIC))
                .isNotNull()
                .satisfies(header ->
                        assertThat(new String(header.value())).isEqualTo("original-topic"));

        assertThat(headers.lastHeader(DlqHeadersNames.ORIGINAL_PARTITION))
                .satisfies(header ->
                        assertThat(new String(header.value())).isEqualTo("1"));

        assertThat(headers.lastHeader(DlqHeadersNames.ORIGINAL_OFFSET))
                .satisfies(header ->
                        assertThat(new String(header.value())).isEqualTo("12345"));

        assertThat(headers.lastHeader(DlqHeadersNames.EXCEPTION_FQNC))
                .satisfies(header ->
                        assertThat(new String(header.value())).isEqualTo("java.lang.RuntimeException"));

        assertThat(headers.lastHeader(DlqHeadersNames.EXCEPTION_MESSAGE))
                .satisfies(header ->
                        assertThat(new String(header.value())).isEqualTo("Test exception"));

        assertThat(headers.lastHeader(DlqHeadersNames.RETRY_ATTEMPTS))
                .satisfies(header ->
                        assertThat(new String(header.value())).isEqualTo("2"));
    }

    @Test
    void addStandardHeaders_ShouldHandleNullValues() {
        // Given
        RecordHeaders headers = new RecordHeaders();
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "topic", 0, 0L, null, null
        );

        Throwable exception = new RuntimeException((String) null);

        // When
        DlqHeaders.addStandardHeaders(headers, record, exception, 1);

        // Then - не должно быть исключений
        assertThat(headers.lastHeader(DlqHeadersNames.ORIGINAL_TOPIC)).isNotNull();
        assertThat(headers.lastHeader(DlqHeadersNames.EXCEPTION_MESSAGE)).isNull();
    }

    @Test
    void addStandardHeaders_ShouldThrowNpeWhenHeadersNull() {
        // Given
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0L, "key", "value");
        Throwable exception = new RuntimeException("error");

        // When & Then
        assertThatThrownBy(() ->
                DlqHeaders.addStandardHeaders(null, record, exception, 1)
        ).isInstanceOf(NullPointerException.class);
    }

    @Test
    void addStandardHeaders_ShouldReplaceExistingHeaders() {
        // Given
        RecordHeaders headers = new RecordHeaders();
        headers.add(DlqHeadersNames.ORIGINAL_TOPIC, "old-topic".getBytes());

        ConsumerRecord<String, String> record = new ConsumerRecord<>("new-topic", 0, 0L, "key", "value");
        Throwable exception = new RuntimeException("error");

        // When
        DlqHeaders.addStandardHeaders(headers, record, exception, 1);

        // Then
        assertThat(headers.headers(DlqHeadersNames.ORIGINAL_TOPIC)).hasSize(1);
        assertThat(new String(headers.lastHeader(DlqHeadersNames.ORIGINAL_TOPIC).value()))
                .isEqualTo("new-topic");
    }
}