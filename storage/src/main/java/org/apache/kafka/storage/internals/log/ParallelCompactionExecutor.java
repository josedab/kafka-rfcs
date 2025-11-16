/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.metrics.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Executes compaction tasks in parallel using a work-stealing thread pool.
 * <p>
 * This executor uses Java's ForkJoinPool in async mode to enable efficient
 * work stealing across threads. Tasks are submitted concurrently and the pool
 * automatically balances load across available threads.
 * <p>
 * Benefits:
 * - Better CPU utilization through work stealing
 * - Lower latency for small tasks
 * - Automatic load balancing
 * - Support for large numbers of concurrent tasks
 */
public class ParallelCompactionExecutor {
    private static final Logger log = LoggerFactory.getLogger(ParallelCompactionExecutor.class);

    private final int numThreads;
    private final long timeoutMs;
    private final ForkJoinPool pool;
    private final CompactionMetrics metrics;
    private final AtomicLong tasksExecuted = new AtomicLong(0);
    private final AtomicLong tasksFailed = new AtomicLong(0);

    public ParallelCompactionExecutor(int numThreads, long timeoutMs, Metrics kafkaMetrics) {
        this.numThreads = numThreads;
        this.timeoutMs = timeoutMs;
        this.metrics = new CompactionMetrics(kafkaMetrics);

        // Create work-stealing pool with async mode enabled
        this.pool = new ForkJoinPool(
            numThreads,
            new CompactionWorkerThreadFactory(),
            (thread, throwable) -> {
                log.error("Uncaught exception in compaction thread {}", thread.getName(), throwable);
                tasksFailed.incrementAndGet();
            },
            true // async mode for better work stealing
        );

        log.info("Initialized ParallelCompactionExecutor with {} threads, timeout={}ms",
            numThreads, timeoutMs);
    }

    /**
     * Execute a compaction plan by running all tasks in parallel.
     *
     * @param plan The compaction plan to execute
     * @param strategy The compaction strategy to use for executing tasks
     * @return List of compaction results
     * @throws CompactionException if execution fails
     */
    public List<CompactionResult> execute(CompactionPlan plan, CompactionStrategy strategy)
            throws CompactionException {

        if (!plan.hasTasks()) {
            log.debug("No tasks to execute in compaction plan");
            return new ArrayList<>();
        }

        log.info("Executing compaction plan with {} tasks using {} threads",
            plan.size(), numThreads);

        long startTimeMs = System.currentTimeMillis();

        try {
            // Submit all compaction tasks asynchronously
            List<CompletableFuture<CompactionResult>> futures = plan.getTasks().stream()
                .map(task -> CompletableFuture.supplyAsync(
                    () -> executeTask(task, strategy),
                    pool
                ))
                .collect(Collectors.toList());

            // Wait for all tasks to complete with timeout
            CompletableFuture<Void> allTasks = CompletableFuture.allOf(
                futures.toArray(new CompletableFuture[0])
            );

            try {
                allTasks.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                log.error("Compaction tasks timed out after {}ms", timeoutMs);
                throw new CompactionException("Compaction timed out", e);
            }

            // Collect results
            List<CompactionResult> results = new ArrayList<>();
            for (CompletableFuture<CompactionResult> future : futures) {
                try {
                    CompactionResult result = future.get();
                    results.add(result);

                    if (result.isSuccessful()) {
                        tasksExecuted.incrementAndGet();
                        metrics.recordCompactionSuccess(result);
                    } else {
                        tasksFailed.incrementAndGet();
                        metrics.recordCompactionFailure(result);
                    }
                } catch (ExecutionException e) {
                    log.error("Task execution failed", e.getCause());
                    tasksFailed.incrementAndGet();
                    throw new CompactionException("Task execution failed", e.getCause());
                }
            }

            long durationMs = System.currentTimeMillis() - startTimeMs;
            log.info("Completed {} compaction tasks in {}ms", results.size(), durationMs);

            return results;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CompactionException("Compaction interrupted", e);
        }
    }

    /**
     * Execute a single compaction task.
     */
    private CompactionResult executeTask(CompactionTask task, CompactionStrategy strategy) {
        long startTimeMs = System.currentTimeMillis();

        try {
            log.debug("Executing task on thread {}: {}",
                Thread.currentThread().getName(), task);

            CompactionResult result = strategy.executeTask(task);

            long durationMs = System.currentTimeMillis() - startTimeMs;
            log.debug("Task completed in {}ms: {}", durationMs, result);

            return result;

        } catch (Exception e) {
            log.error("Task execution failed", e);
            long durationMs = System.currentTimeMillis() - startTimeMs;

            return CompactionResult.builder(task)
                .durationMs(durationMs)
                .errorMessage(e.getMessage())
                .build();
        }
    }

    /**
     * Get the current pool size.
     */
    public int getPoolSize() {
        return pool.getPoolSize();
    }

    /**
     * Get the number of active threads.
     */
    public int getActiveThreadCount() {
        return pool.getActiveThreadCount();
    }

    /**
     * Get the number of tasks currently queued.
     */
    public long getQueuedTaskCount() {
        return pool.getQueuedTaskCount();
    }

    /**
     * Get execution statistics.
     */
    public ExecutorStats getStats() {
        return new ExecutorStats(
            tasksExecuted.get(),
            tasksFailed.get(),
            pool.getPoolSize(),
            pool.getActiveThreadCount(),
            pool.getQueuedTaskCount()
        );
    }

    /**
     * Shutdown the executor gracefully.
     */
    public void shutdown() {
        log.info("Shutting down ParallelCompactionExecutor");
        pool.shutdown();
        try {
            if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
                log.warn("Executor did not terminate in 30 seconds, forcing shutdown");
                pool.shutdownNow();
            }
        } catch (InterruptedException e) {
            log.error("Interrupted while waiting for executor shutdown", e);
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("ParallelCompactionExecutor shutdown complete: executed={}, failed={}",
            tasksExecuted.get(), tasksFailed.get());
    }

    /**
     * Custom thread factory for compaction workers.
     */
    private static class CompactionWorkerThreadFactory implements ForkJoinPool.ForkJoinWorkerThreadFactory {
        private static final AtomicLong threadCounter = new AtomicLong(0);

        @Override
        public ForkJoinWorkerThread newThread(ForkJoinPool pool) {
            ForkJoinWorkerThread thread = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
            thread.setName("compaction-worker-" + threadCounter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }

    /**
     * Metrics tracking for compaction execution.
     */
    private static class CompactionMetrics {
        private final Metrics kafkaMetrics;
        private final AtomicLong totalBytesRead = new AtomicLong(0);
        private final AtomicLong totalBytesWritten = new AtomicLong(0);
        private final AtomicLong totalRecordsProcessed = new AtomicLong(0);

        public CompactionMetrics(Metrics kafkaMetrics) {
            this.kafkaMetrics = kafkaMetrics;
        }

        public void recordCompactionSuccess(CompactionResult result) {
            totalBytesRead.addAndGet(result.getBytesRead());
            totalBytesWritten.addAndGet(result.getBytesWritten());
            totalRecordsProcessed.addAndGet(result.getRecordsProcessed());
        }

        public void recordCompactionFailure(CompactionResult result) {
            log.warn("Compaction failed: {}", result.getErrorMessage());
        }

        public long getTotalBytesRead() {
            return totalBytesRead.get();
        }

        public long getTotalBytesWritten() {
            return totalBytesWritten.get();
        }

        public long getTotalRecordsProcessed() {
            return totalRecordsProcessed.get();
        }
    }

    /**
     * Executor statistics.
     */
    public static class ExecutorStats {
        public final long tasksExecuted;
        public final long tasksFailed;
        public final int poolSize;
        public final int activeThreads;
        public final long queuedTasks;

        public ExecutorStats(long tasksExecuted, long tasksFailed, int poolSize,
                           int activeThreads, long queuedTasks) {
            this.tasksExecuted = tasksExecuted;
            this.tasksFailed = tasksFailed;
            this.poolSize = poolSize;
            this.activeThreads = activeThreads;
            this.queuedTasks = queuedTasks;
        }

        @Override
        public String toString() {
            return "ExecutorStats{" +
                "executed=" + tasksExecuted +
                ", failed=" + tasksFailed +
                ", poolSize=" + poolSize +
                ", activeThreads=" + activeThreads +
                ", queuedTasks=" + queuedTasks +
                '}';
        }
    }

    /**
     * Exception thrown when compaction execution fails.
     */
    public static class CompactionException extends Exception {
        public CompactionException(String message) {
            super(message);
        }

        public CompactionException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
