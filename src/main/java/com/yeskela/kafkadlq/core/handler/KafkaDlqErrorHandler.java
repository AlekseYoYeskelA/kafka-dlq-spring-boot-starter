package com.yeskela.kafkadlq.core.handler;

import com.yeskela.kafkadlq.core.retry.DlqRetryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.nio.charset.StandardCharsets;
import java.util.Objects;


@Slf4j
@RequiredArgsConstructor
public class KafkaDlqErrorHandler implements CommonErrorHandler {

    private final DlqRetryService retryService;

    @Override
    public boolean handleOne(Exception thrownException,
                             ConsumerRecord<?, ?> record,
                             Consumer<?, ?> consumer,
                             MessageListenerContainer container) {

        log.error("Kafka listener error, topic={}, partition={}, offset={}",
                record.topic(), record.partition(), record.offset(), thrownException);

        byte[] key = toBytes(record.key());
        byte[] value = toBytes(record.value());

        retryService.retry(record, thrownException);

        // true = ошибка обработана, offset будет закоммичен
        return true;
    }



    @Override
    public void handleBatch(Exception thrownException,
                            ConsumerRecords<?, ?> records,
                            Consumer<?, ?> consumer,
                            MessageListenerContainer container,
                            Runnable invokeListener) {
        log.error("Kafka batch listener error, records={}, cause={}",
                records.count(), thrownException.getCause(), thrownException);

        for (ConsumerRecord<?, ?> record : records) {
            byte[] key = toBytes(record.key());
            byte[] value = toBytes(record.value());
            retryService.retry(record, thrownException);
        }
    }

    @Override
    public void handleOtherException(Exception thrownException,
                                     Consumer<?, ?> consumer,
                                     MessageListenerContainer container,
                                     boolean batchListener) {
        log.error("Kafka container-level exception, batchListener={}", batchListener, thrownException);
    }

    private byte[] toBytes(Object value) {
        if (Objects.isNull(value)) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        return value.toString().getBytes(StandardCharsets.UTF_8);
    }
}
