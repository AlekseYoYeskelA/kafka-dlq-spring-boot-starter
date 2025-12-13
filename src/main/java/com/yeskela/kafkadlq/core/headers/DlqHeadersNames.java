package com.yeskela.kafkadlq.core.headers;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.KafkaHeaders;

@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class DlqHeadersNames {

    public static final String ORIGINAL_TOPIC = KafkaHeaders.DLT_ORIGINAL_TOPIC;
    public static final String ORIGINAL_PARTITION = KafkaHeaders.DLT_ORIGINAL_PARTITION;
    public static final String ORIGINAL_OFFSET = KafkaHeaders.DLT_ORIGINAL_OFFSET;
    public static final String ORIGINAL_TIMESTAMP = KafkaHeaders.DLT_ORIGINAL_TIMESTAMP;
    public static final String EXCEPTION_FQNC = KafkaHeaders.DLT_EXCEPTION_FQCN;
    public static final String EXCEPTION_MESSAGE = KafkaHeaders.DLT_EXCEPTION_MESSAGE;
    public static final String RETRY_ATTEMPTS = "x-dlt-retry-attempts";
}
