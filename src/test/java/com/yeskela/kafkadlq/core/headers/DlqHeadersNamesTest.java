package com.yeskela.kafkadlq.core.headers;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class DlqHeadersNamesTest {
    @Test
    void shouldHaveCorrectHeaderNames() {
        // Проверяем, что все константы имеют правильные значения
        assertThat(DlqHeadersNames.ORIGINAL_TOPIC).isEqualTo("kafka_dlt-original-topic");
        assertThat(DlqHeadersNames.ORIGINAL_PARTITION).isEqualTo("kafka_dlt-original-partition");
        assertThat(DlqHeadersNames.ORIGINAL_OFFSET).isEqualTo("kafka_dlt-original-offset");
        assertThat(DlqHeadersNames.ORIGINAL_TIMESTAMP).isEqualTo("kafka_dlt-original-timestamp");
        assertThat(DlqHeadersNames.EXCEPTION_FQNC).isEqualTo("kafka_dlt-exception-fqcn");
        assertThat(DlqHeadersNames.EXCEPTION_MESSAGE).isEqualTo("kafka_dlt-exception-message");
        assertThat(DlqHeadersNames.RETRY_ATTEMPTS).isEqualTo("x-dlt-retry-attempts");
    }
}
