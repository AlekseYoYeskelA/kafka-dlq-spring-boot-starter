package com.yeskela.kafkadlq.config;

import com.yeskela.kafkadlq.properties.DlqProperties;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class KafkaDlqProducerConfigTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaDlqProducerConfig.class))
            .withBean(DlqProperties.class, DlqProperties::new);

    @Test
    void shouldCreateProducerFactory() {
        contextRunner.run(context -> {
            assertThat(context).hasBean("dlqProducerFactory");

            ProducerFactory<byte[], byte[]> factory =
                    context.getBean("dlqProducerFactory", ProducerFactory.class);
            assertThat(factory).isNotNull();

            Map<String, Object> configs = factory.getConfigurationProperties();
            assertThat(configs.get(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG))
                    .isEqualTo(org.apache.kafka.common.serialization.ByteArraySerializer.class);
            assertThat(configs.get(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG))
                    .isEqualTo(org.apache.kafka.common.serialization.ByteArraySerializer.class);
            assertThat(configs.get(ProducerConfig.RETRIES_CONFIG))
                    .isEqualTo(0);
        });
    }

    @Test
    void shouldCreateKafkaTemplate() {
        contextRunner.run(context -> {
            assertThat(context).hasBean("dlqKafkaTemplate");

            KafkaTemplate<byte[], byte[]> template =
                    context.getBean("dlqKafkaTemplate", KafkaTemplate.class);
            assertThat(template).isNotNull();
        });
    }

    @Test
    void shouldNotOverrideExistingBeans() {
        contextRunner
                .withBean("dlqProducerFactory", ProducerFactory.class, () ->
                        mock(ProducerFactory.class))
                .withBean("dlqKafkaTemplate", KafkaTemplate.class, () ->
                        mock(KafkaTemplate.class))
                .run(context -> {
                    // Should use existing beans instead of creating new ones
                    assertThat(context).hasBean("dlqProducerFactory");
                    assertThat(context).hasBean("dlqKafkaTemplate");
                });
    }
}