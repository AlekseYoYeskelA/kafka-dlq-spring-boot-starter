package com.yeskela.kafkadlq.core.headers;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DlqHeaders {

    public static void addStandardHeaders(Headers headers, ConsumerRecord<?, ?> record, Throwable exception, int attempt) {
        Objects.requireNonNull(headers);

        add(headers, DlqHeadersNames.ORIGINAL_TOPIC, record.topic());
        add(headers, DlqHeadersNames.ORIGINAL_PARTITION, record.partition());
        add(headers, DlqHeadersNames.ORIGINAL_OFFSET, record.offset());
        add(headers, DlqHeadersNames.ORIGINAL_TIMESTAMP, record.timestamp());
        add(headers, DlqHeadersNames.EXCEPTION_FQNC, exception.getClass().getName());
        add(headers, DlqHeadersNames.EXCEPTION_MESSAGE, exception.getMessage());
        add(headers, DlqHeadersNames.RETRY_ATTEMPTS, attempt);
    }

    private static void add(Headers headers, String key, Object value) {
        if (Objects.isNull(value)) {
            return;
        }
        headers.remove(key);
        headers.add(new RecordHeader(key, String.valueOf(value).getBytes(StandardCharsets.UTF_8)));
    }
}

