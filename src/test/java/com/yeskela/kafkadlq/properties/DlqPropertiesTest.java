package com.yeskela.kafkadlq.properties;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DlqPropertiesTest {

    private Validator validator;

    @BeforeEach
    void setUp() {
        try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
            validator = factory.getValidator();
        }
    }

    @Test
    void shouldHaveDefaultValues() {
        // Given
        DlqProperties properties = new DlqProperties();

        // Then
        assertThat(properties.getTopic()).isEqualTo("default-dlq-topic");
        assertThat(properties.getRetryAttempts()).isEqualTo(3);
        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.isAsync()).isFalse();

        // Executor defaults
        assertThat(properties.getExecutor().getCorePoolSize()).isEqualTo(2);
        assertThat(properties.getExecutor().getMaxPoolSize()).isEqualTo(4);
        assertThat(properties.getExecutor().getQueueCapacity()).isEqualTo(1024);
        assertThat(properties.getExecutor().getKeepAliveSeconds()).isEqualTo(60);

        // Backoff defaults
        assertThat(properties.getBackoff().getInitialInterval()).isEqualTo(200L);
        assertThat(properties.getBackoff().getMaxInterval()).isEqualTo(2000L);
        assertThat(properties.getBackoff().getMultiplier()).isEqualTo(2.0);
    }

    @Test
    void shouldValidateTopicNotNull() {
        // Given
        DlqProperties properties = new DlqProperties();
        properties.setTopic(null);

        // When
        var violations = validator.validate(properties);

        // Then
        assertThat(violations).isNotEmpty();
        assertThat(violations.iterator().next().getMessage())
                .contains("must not be blank");
    }

    @Test
    void shouldValidateRetryAttemptsMinValue() {
        // Given
        DlqProperties properties = new DlqProperties();
        properties.setRetryAttempts(0);

        // When
        var violations = validator.validate(properties);

        // Then
        assertThat(violations).isNotEmpty();
        assertThat(violations.iterator().next().getMessage())
                .contains("must be greater than or equal to 1");
    }

    @Test
    void shouldSetAndGetValues() {
        // Given
        DlqProperties properties = new DlqProperties();

        // When
        properties.setTopic("custom-dlq");
        properties.setRetryAttempts(5);
        properties.setEnabled(false);
        properties.setAsync(true);

        DlqProperties.ExecutorProperties executor = new DlqProperties.ExecutorProperties();
        executor.setCorePoolSize(5);
        executor.setMaxPoolSize(10);
        executor.setQueueCapacity(2048);
        executor.setKeepAliveSeconds(120);
        properties.setExecutor(executor);

        DlqProperties.BackoffProperties backoff = new DlqProperties.BackoffProperties();
        backoff.setInitialInterval(500L);
        backoff.setMaxInterval(5000L);
        backoff.setMultiplier(3.0);
        properties.setBackoff(backoff);

        // Then
        assertThat(properties.getTopic()).isEqualTo("custom-dlq");
        assertThat(properties.getRetryAttempts()).isEqualTo(5);
        assertThat(properties.isEnabled()).isFalse();
        assertThat(properties.isAsync()).isTrue();
        assertThat(properties.getExecutor().getCorePoolSize()).isEqualTo(5);
        assertThat(properties.getBackoff().getInitialInterval()).isEqualTo(500L);
    }
}