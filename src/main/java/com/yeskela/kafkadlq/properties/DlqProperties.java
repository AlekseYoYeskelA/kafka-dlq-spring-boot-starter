package com.yeskela.kafkadlq.properties;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Data
@Validated
@ConfigurationProperties(prefix = "kafka.dlt")
public class DlqProperties {

    @NotBlank
    private String topic = "default-dlq-topic";

    @Min(1)
    private int retryAttempts = 3;

    private boolean enabled = true;

    private boolean async = false;

    private ExecutorProperties executor = new ExecutorProperties();

    private BackoffProperties backoff = new BackoffProperties();

    @Data
    public static class ExecutorProperties {

        @Min(1)
        private int corePoolSize = 2;

        @Min(1)
        private int maxPoolSize = 4;

        @Min(0)
        private int queueCapacity = 1024;

        @Min(1)
        private int keepAliveSeconds = 60;
    }

    @Data

    public static class BackoffProperties {
        private long initialInterval = 200L;

        private long maxInterval = 2000L;

        private double multiplier = 2.0;
    }
}
