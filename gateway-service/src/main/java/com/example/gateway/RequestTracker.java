package com.example.gateway;

import com.example.common.WorkResponse;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RequestTracker {
    private static final Logger log = LoggerFactory.getLogger(RequestTracker.class);
    private final Map<String, CompletableFuture<WorkResponse>> pendingRequests = new ConcurrentHashMap<>();

    public CompletableFuture<WorkResponse> track(String correlationId) {
        CompletableFuture<WorkResponse> future = new CompletableFuture<>();
        pendingRequests.put(correlationId, future);
        return future;
    }

    public void complete(String correlationId, WorkResponse response) {
        CompletableFuture<WorkResponse> future = pendingRequests.remove(correlationId);
        if (future != null) {
            log.info("Completing request for correlationId: {}", correlationId);
            future.complete(response);
        } else {
            log.warn("Received response for unknown correlationId: {}", correlationId);
        }
    }

    public void fail(String correlationId, Throwable t) {
        CompletableFuture<WorkResponse> future = pendingRequests.remove(correlationId);
        if (future != null) {
            future.completeExceptionally(t);
        }
    }
}
