package com.yeskela.kafkadlq.core.retry;

import com.yeskela.kafkadlq.core.headers.DlqHeaders;
import com.yeskela.kafkadlq.core.sender.DlqSender;
import com.yeskela.kafkadlq.properties.DlqProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.retry.backoff.BackOffContext;
import org.springframework.retry.backoff.BackOffInterruptedException;
import org.springframework.retry.backoff.BackOffPolicy;

@Slf4j
@RequiredArgsConstructor
public class DlqRetryServiceImpl implements DlqRetryService {

    private final DlqSender sender;
    private final DlqProperties properties;
    private final BackOffPolicy backOffPolicy;

    @Override
    public void retry(ConsumerRecord<?, ?> record, Exception cause) {

        int maxAttempts = properties.getRetryAttempts();
        BackOffContext backOffContext = backOffPolicy.start(null);

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                log.debug("DLQ send attempt {}/{} for topic={}, partition={}, offset={}",
                        attempt,
                        maxAttempts,
                        record.topic(),
                        record.partition(),
                        record.offset()
                );

                // Добавляем стандартные DLT headers
                DlqHeaders.addStandardHeaders(
                        record.headers(),
                        record,
                        cause,
                        attempt
                );

                // Отправляем в DLQ
                sender.send(
                        toBytes(record.key()),
                        toBytes(record.value()),
                        record.headers()
                ).join();

                // Успех — выходим
                log.info("DLQ send succeeded after {} attempt(s) for topic={}, offset={}",
                        attempt,
                        record.topic(),
                        record.offset()
                );
                return;

            } catch (Exception ex) {

                log.warn("DLQ send failed on attempt {}/{}", attempt, maxAttempts, ex);

                // 4️⃣ Если есть ещё попытки — делаем backoff
                if (attempt < maxAttempts) {
                    try {
                        backOffPolicy.backOff(backOffContext);
                    } catch (BackOffInterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        log.error("DLQ retry interrupted", interrupted);
                        return;
                    }
                }
            }
        }

        // Все попытки исчерпаны
        log.error("DLQ send permanently failed after {} attempts for topic={}, offset={}",
                maxAttempts,
                record.topic(),
                record.offset()
        );
    }

    private byte[] toBytes(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        return value.toString().getBytes();
    }
}