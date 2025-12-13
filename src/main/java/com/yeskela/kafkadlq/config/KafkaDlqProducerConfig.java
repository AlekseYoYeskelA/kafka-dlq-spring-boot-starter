package com.yeskela.kafkadlq.config;

import com.yeskela.kafkadlq.properties.DlqProperties;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@Configuration
public class KafkaDlqProducerConfig {

    @Bean
    @ConditionalOnMissingBean(name = "dlqProducerFactory")
    public ProducerFactory<byte[], byte[]> dlqProducerFactory(DlqProperties properties) {
        log.info("Initializing DLQ ProducerFactory with topic={}, async={}",
                properties.getTopic(), properties.isAsync());

        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.RETRIES_CONFIG, 0);

        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    @ConditionalOnMissingBean(name = "dlqKafkaTemplate")
    public KafkaTemplate<byte[], byte[]> dlqKafkaTemplate(ProducerFactory<byte[], byte[]> dlqProducerFactory) {
        log.info("Creating DLQ KafkaTemplate");
        return new KafkaTemplate<>(dlqProducerFactory);
    }


}
