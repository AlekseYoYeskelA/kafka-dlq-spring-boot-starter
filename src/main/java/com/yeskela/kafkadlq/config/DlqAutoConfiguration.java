package com.yeskela.kafkadlq.config;

import com.yeskela.kafkadlq.core.handler.KafkaDlqErrorHandler;
import com.yeskela.kafkadlq.core.retry.DlqRetryService;
import com.yeskela.kafkadlq.core.retry.DlqRetryServiceImpl;
import com.yeskela.kafkadlq.core.sender.AsyncDlqSender;
import com.yeskela.kafkadlq.core.sender.DlqSender;
import com.yeskela.kafkadlq.core.sender.SyncDlqSender;
import com.yeskela.kafkadlq.properties.DlqProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.backoff.BackOffPolicy;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

@Slf4j
@Configuration
@EnableConfigurationProperties(DlqProperties.class)
@ConditionalOnProperty(prefix = "kafka.dlq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DlqAutoConfiguration {


    @Bean
    @ConditionalOnMissingBean(DlqSender.class)
    public DlqSender dlqSender(KafkaTemplate<byte[], byte[]> kafkaTemplate, DlqProperties properties) {

        String topic = properties.getTopic();

        if (properties.isAsync()) {
            log.info("Configuring ASYNQ DLQ sender for topic={}", topic);
            return new AsyncDlqSender(kafkaTemplate, topic);
        }

        log.info("Configuring SYNC DLQ sender for topic={}", topic);
        return new SyncDlqSender(kafkaTemplate, topic);
    }


    @Bean
    @ConditionalOnMissingBean(name = "dlqRetryService")
    public DlqRetryService dlqRetryService(DlqSender sender, DlqProperties properties, BackOffPolicy backOffPolicy) {
        log.info("Initializing DlqRetryService");
        return new DlqRetryServiceImpl(sender, properties, backOffPolicy);
    }

    @Bean
    @ConditionalOnMissingBean(name = "kafkaDlqErrorHandler")
    public KafkaDlqErrorHandler kafkaDlqErrorHandler(DlqRetryService retryService) {
        log.info("Initializing KafkaDlqErrorHandler");
        return new KafkaDlqErrorHandler(retryService);
    }

    @Bean
    @ConditionalOnMissingBean(name = "dlqBackOffPolicy")
    public BackOffPolicy dlqBackOffPolicy(DlqProperties properties) {
        var backoff = properties.getBackoff();

        ExponentialBackOffPolicy policy = new ExponentialBackOffPolicy();
        policy.setInitialInterval(backoff.getInitialInterval());
        policy.setMultiplier(backoff.getMultiplier());
        policy.setMaxInterval(backoff.getMaxInterval());
        return policy;
    }


    @Bean
    @ConditionalOnMissingBean(name = "dlqExecutor")
    public Executor dlqExecutor(DlqProperties properties) {
        DlqProperties.ExecutorProperties executorProperties = properties.getExecutor();

        log.info("Initializing DlqExecutor with executor properties: corePoolSize={}, maxPoolSize={}, queueCapacity={}",
                executorProperties.getCorePoolSize(),
                executorProperties.getMaxPoolSize(),
                executorProperties.getQueueCapacity()
        );

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(executorProperties.getCorePoolSize());
        executor.setMaxPoolSize(executorProperties.getMaxPoolSize());
        executor.setQueueCapacity(executorProperties.getQueueCapacity());
        executor.initialize();

        return executor;
    }


//    @Bean
//    @ConditionalOnMissingBean(name = "dlqExecutor")
//    public Executor dlqExecutor(DlqProperties properties) {
//        var p = properties.getExecutor();
//
//        log.info("Initializing DLQ executor: core={}, max={}, queue={}",
//                p.getCorePoolSize(),
//                p.getMaxPoolSize(),
//                p.getQueueCapacity()
//        );
//
//        return new ThreadPoolExecutor(
//                p.getCorePoolSize(),
//                p.getMaxPoolSize(),
//                p.getKeepAliveSeconds(),
//                TimeUnit.SECONDS,
//                new LinkedBlockingDeque<>(p.getQueueCapacity()),
//                runnable -> {
//                    Thread thread = new Thread(runnable);
//                    thread.setName("dlq-executor-" + thread.getId());
//                    thread.setDaemon(true);
//                    return thread;
//                },
//                new ThreadPoolExecutor.CallerRunsPolicy()
//        );
//    }

}
