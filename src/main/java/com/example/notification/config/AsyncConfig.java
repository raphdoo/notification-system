package com.example.notification.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

/**
 * Async and scheduling configuration.
 *
 * @EnableScheduling activates Spring's @Scheduled annotation processing.
 * Without this, the RetryService's @Scheduled methods would never run.
 *
 * @EnableAsync enables Spring's @Async annotation processing.
 * Used for non-blocking operations where we don't want to block
 * the current thread (e.g., sending WebSocket pushes after in-app delivery).
 *
 * THREAD POOL SIZING RATIONALE:
 * - Core pool size: 5 — always-alive threads ready for immediate work.
 * - Max pool size: 20 — allows bursting during traffic spikes.
 * - Queue capacity: 100 — holds tasks while threads are busy.
 *   If queue fills AND threads = max, further tasks are rejected.
 *   Monitor for RejectedExecutionException in production.
 *
 * For the retry scheduler and fanout async tasks, this provides
 * enough headroom without over-provisioning threads (which wastes memory).
 */
@Configuration
@EnableAsync
@EnableScheduling
public class AsyncConfig {

    /**
     * Thread pool for @Async operations.
     * Named "notificationTaskExecutor" for easy identification in thread dumps.
     */
    @Bean(name = "notificationTaskExecutor")
    public Executor notificationTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();

        // Minimum threads always running (ready for immediate tasks).
        executor.setCorePoolSize(5);

        // Maximum threads (burst capacity for traffic spikes).
        executor.setMaxPoolSize(20);

        // Work queue depth (tasks wait here when all threads are busy).
        executor.setQueueCapacity(100);

        // Thread name prefix — makes logs and thread dumps readable.
        executor.setThreadNamePrefix("notification-async-");

        // Wait for running tasks to complete on shutdown.
        // Prevents dropping in-flight notifications during deployments.
        executor.setWaitForTasksToCompleteOnShutdown(true);

        // Maximum time to wait for running tasks on shutdown (30 seconds).
        executor.setAwaitTerminationSeconds(30);

        executor.initialize();
        return executor;
    }
}
