package com.yeskela.kafkadlq.core.sender;

import com.yeskela.kafkadlq.properties.DlqProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

@Slf4j
public class AsyncDlqSender extends AbstractDlqSender {

    public AsyncDlqSender(KafkaTemplate<byte[], byte[]> kafkaTemplate, String dlqTopic) {
        super(kafkaTemplate, dlqTopic);
    }

    @Override
    public CompletableFuture<Void> send(byte[] key, byte[] value, Headers headers) {

        ProducerRecord<byte[], byte[]> record = buildRecord(key, value, headers);

        return kafkaTemplate.send(record)
                .thenAccept(result -> {
                            var metadata = result.getRecordMetadata();
                            log.debug("DLQ async send success, topic={}, partition={}, offset={}",
                                    metadata.topic(),
                                    metadata.partition(),
                                    metadata.offset());
                        }
                );
    }
}
