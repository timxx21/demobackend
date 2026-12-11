package com.example.demo.service;

import com.example.demo.dto.InboxEvent;
import com.example.demo.repository.InboxRepository;
import jakarta.annotation.PreDestroy;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class PingWorker {

    private static final String MAIN_QUEUE = "task-queue";
    private static final String DLQ_NAME = "task-queue-dlq";
    private static final int MAX_ATTEMPTS = 3;

    private final StringRedisTemplate redisTemplate;
    private final InboxRepository inboxRepository;
    private final HealthCheckService healthCheckService;
    private final TaskCompletionService completionService;

    private final ExecutorService workerPool = Executors.newFixedThreadPool(5);
    private final ExecutorService networkPool = Executors.newFixedThreadPool(10);

    public PingWorker(StringRedisTemplate redisTemplate,
                      InboxRepository inboxRepository,
                      HealthCheckService healthCheckService,
                      TaskCompletionService completionService) {
        this.redisTemplate = redisTemplate;
        this.inboxRepository = inboxRepository;
        this.healthCheckService = healthCheckService;
        this.completionService = completionService;
    }

    @Scheduled(fixedDelay = 2000)
    public void consumeFromRedis() {
        for (int i = 0; i < 10; i++) {
            String rawPayload = redisTemplate.opsForList().rightPop(MAIN_QUEUE);
            if (rawPayload == null) {
                break;
            }
            workerPool.submit(() -> handlePayload(rawPayload));
        }
    }

    private void handlePayload(String rawPayload) {
        String[] segments = rawPayload.split("\\|");
        if (segments.length < 4) {
            return;
        }

        String eventId = segments[0];
        UUID taskId = UUID.fromString(segments[1]);
        String itemIndex = segments[2];
        String targetUrl = segments[3];
        int currentAttempt = segments.length >= 5 ? Integer.parseInt(segments[4]) : 0;

        String inboxKey = eventId + "_" + itemIndex + "_" + targetUrl;
        if (!claimInInbox(inboxKey)) {
            return;
        }

        int httpCode = CompletableFuture
                .supplyAsync(() -> healthCheckService.pingUrl(targetUrl), networkPool)
                .join();

        if (httpCode == 0) {
            int nextAttempt = currentAttempt + 1;
            if (nextAttempt < MAX_ATTEMPTS) {
                inboxRepository.deleteById(inboxKey);
                String retryPayload = eventId + "|" + taskId + "|" + itemIndex + "|" + targetUrl + "|" + nextAttempt;
                redisTemplate.opsForList().leftPush(MAIN_QUEUE, retryPayload);
            } else {
                String dlqPayload = eventId + "|" + taskId + "|" + itemIndex + "|" + targetUrl + "|" + nextAttempt;
                redisTemplate.opsForList().leftPush(DLQ_NAME, dlqPayload);
                completionService.recordOutcome(
                        taskId,
                        targetUrl,
                        0,
                        nextAttempt,
                        "Timeout or connection refused after " + MAX_ATTEMPTS + " attempts"
                );
            }
            return;
        }

        completionService.recordOutcome(taskId, targetUrl, httpCode, currentAttempt + 1, null);
    }


    private boolean claimInInbox(String key) {
        if (inboxRepository.existsById(key)) {
            return false;
        }
        try {
            inboxRepository.saveAndFlush(new InboxEvent(key));
            return true;
        } catch (Exception ex) {
            return false;
        }
    }

    @PreDestroy
    public void shutdownPools() {
        workerPool.shutdown();
        networkPool.shutdown();
    }
}
