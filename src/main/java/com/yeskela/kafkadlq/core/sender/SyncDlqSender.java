package com.yeskela.kafkadlq.core.sender;

import com.yeskela.kafkadlq.properties.DlqProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

@Slf4j
public class SyncDlqSender extends AbstractDlqSender {

    public SyncDlqSender(KafkaTemplate<byte[], byte[]> kafkaTemplate, String dlqTopic) {
        super(kafkaTemplate, dlqTopic);
    }

    @Override
    public CompletableFuture<Void> send(byte[] key, byte[] value, Headers headers) {

        ProducerRecord<byte[], byte[]> record = buildRecord(key, value, headers);

        try {
            kafkaTemplate.send(record).get();

            log.debug("DLQ sync send success");

            return CompletableFuture.completedFuture(null);

        } catch (Exception ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }
}
