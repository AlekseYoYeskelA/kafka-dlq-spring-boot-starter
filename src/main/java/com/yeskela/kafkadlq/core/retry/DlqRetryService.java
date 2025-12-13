package com.yeskela.kafkadlq.core.retry;

import org.apache.kafka.clients.consumer.ConsumerRecord;

public interface DlqRetryService {

    void retry(ConsumerRecord<?, ?> consumerRecord, Exception cause);
}
