package com.yeskela.kafkadlq.core.sender;

import org.apache.kafka.common.header.Headers;

import java.util.concurrent.CompletableFuture;

public interface DlqSender {

    CompletableFuture<Void> send(byte[] key, byte[] value, Headers headers);
}
