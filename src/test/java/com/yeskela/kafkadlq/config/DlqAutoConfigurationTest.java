package com.yeskela.kafkadlq.config;

import com.yeskela.kafkadlq.core.handler.KafkaDlqErrorHandler;
import com.yeskela.kafkadlq.core.retry.DlqRetryService;
import com.yeskela.kafkadlq.core.sender.DlqSender;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.backoff.BackOffPolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class DlqAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(DlqAutoConfiguration.class))
            .withBean(KafkaTemplate.class, () -> mock(KafkaTemplate.class))
            .withPropertyValues(
                    "kafka.dlq.enabled=true",
                    "kafka.dlq.topic=test-dlq",
                    "kafka.dlq.retry-attempts=3"
            );

    @Test
    void shouldCreateBeansWhenEnabled() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(DlqSender.class);
            assertThat(context).hasSingleBean(DlqRetryService.class);
            assertThat(context).hasSingleBean(KafkaDlqErrorHandler.class);
            assertThat(context).hasSingleBean(BackOffPolicy.class);
        });
    }

    @Test
    void shouldNotCreateBeansWhenDisabled() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DlqAutoConfiguration.class))
                .withBean(KafkaTemplate.class, () -> mock(KafkaTemplate.class))
                .withPropertyValues("kafka.dlq.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(DlqSender.class);
                    assertThat(context).doesNotHaveBean(DlqRetryService.class);
                    assertThat(context).doesNotHaveBean(KafkaDlqErrorHandler.class);
                });
    }

    @Test
    void shouldCreateSyncSenderByDefault() {
        contextRunner.run(context -> {
            DlqSender sender = context.getBean(DlqSender.class);
            assertThat(sender).isNotNull();
            // We can check the class name since we know the implementation
            assertThat(sender.getClass().getSimpleName()).isEqualTo("SyncDlqSender");
        });
    }

    @Test
    void shouldCreateAsyncSenderWhenConfigured() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DlqAutoConfiguration.class))
                .withBean(KafkaTemplate.class, () -> mock(KafkaTemplate.class))
                .withPropertyValues(
                        "kafka.dlq.enabled=true",
                        "kafka.dlq.async=true",
                        "kafka.dlq.topic=test-dlq"
                )
                .run(context -> {
                    DlqSender sender = context.getBean(DlqSender.class);
                    assertThat(sender).isNotNull();
                    assertThat(sender.getClass().getSimpleName()).isEqualTo("AsyncDlqSender");
                });
    }

    @Test
    void shouldConfigureBackOffPolicy() {
        contextRunner.run(context -> {
            BackOffPolicy backOffPolicy = context.getBean(BackOffPolicy.class);
            assertThat(backOffPolicy).isNotNull();
        });
    }

    @Test
    void shouldCreateExecutorBean() {
        contextRunner.run(context -> {
            // The executor bean is named "dlqExecutor"
            assertThat(context).hasBean("dlqExecutor");
        });
    }
}