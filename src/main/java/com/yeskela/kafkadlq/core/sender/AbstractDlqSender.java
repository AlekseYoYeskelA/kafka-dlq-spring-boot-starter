package com.yeskela.kafkadlq.core.sender;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Objects;

@Slf4j
@RequiredArgsConstructor
public abstract class AbstractDlqSender implements DlqSender {

    protected final KafkaTemplate<byte[], byte[]> kafkaTemplate;
    protected final String dlqTopic;

    protected ProducerRecord<byte[], byte[]> buildRecord(byte[] key, byte[] value, Headers headers) {
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(dlqTopic, key, value);

        if (Objects.nonNull(headers)) {
            headers.forEach(header -> record.headers().add(header));
        }
        return record;
    }
}
