/*
 * Copyright (c) 2026 WSO2 LLC. (http://www.wso2.com) All Rights Reserved.
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.stdlib.tcp;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Queue;

/**
 * Runs the tasks of one connection one at a time, in the order they were submitted.
 * <p>
 * Tasks are submitted from the Netty event loop thread, in the order the bytes were read from the socket.
 * Starting a separate virtual thread per task gives no ordering guarantee, so two consecutive reads could reach
 * the Ballerina service in the wrong order, or run at the same time. This queue keeps a single drain loop per
 * connection instead, so the {@code onBytes} and {@code onClose} calls of a connection never overlap and always
 * follow the read order.
 * <p>
 * The queue also applies back-pressure. Each task has a weight (the number of received bytes it holds). When the
 * total weight of the tasks that have not completed reaches the high-water mark, {@code onHighWater} is called so
 * that the caller can stop reading from the socket. When it falls to the low-water mark, {@code onLowWater} is called
 * so that reading can resume. Without it, a slow {@code onBytes} would let the queued data grow without limit.
 */
final class SerialDispatchQueue {

    private static final Logger log = LoggerFactory.getLogger(SerialDispatchQueue.class);

    private record Entry(Runnable task, long weight) {
    }

    private final Queue<Entry> tasks = new ArrayDeque<>();
    private final long highWaterMark;
    private final long lowWaterMark;
    private final Runnable onHighWater;
    private final Runnable onLowWater;
    private boolean draining = false;
    private boolean paused = false;
    private long pendingWeight = 0;

    /**
     * Creates a queue.
     *
     * @param highWaterMark pending weight at which {@code onHighWater} is called
     * @param lowWaterMark  pending weight at or below which {@code onLowWater} is called after a high-water event
     * @param onHighWater   called when the pending weight reaches the high-water mark. It runs on the thread that
     *                      submitted the task that reached the mark.
     * @param onLowWater    called when the pending weight has dropped to the low-water mark. It runs on the thread
     *                      that drains the queue.
     */
    SerialDispatchQueue(long highWaterMark, long lowWaterMark, Runnable onHighWater, Runnable onLowWater) {
        this.highWaterMark = highWaterMark;
        this.lowWaterMark = lowWaterMark;
        this.onHighWater = onHighWater;
        this.onLowWater = onLowWater;
    }

    /**
     * Adds a task. It runs after all the tasks submitted before it have completed.
     *
     * @param task   the task; it should handle its own errors
     * @param weight the number of received bytes the task holds until it completes, 0 if none
     */
    void submit(Runnable task, long weight) {
        boolean startDrain = false;
        boolean reachedHighWater = false;
        synchronized (this) {
            tasks.add(new Entry(task, weight));
            pendingWeight += weight;
            if (!paused && pendingWeight >= highWaterMark) {
                paused = true;
                reachedHighWater = true;
            }
            if (!draining) {
                draining = true;
                startDrain = true;
            }
        }
        if (reachedHighWater) {
            runCallback(onHighWater);
        }
        if (startDrain) {
            Thread.startVirtualThread(this::drain);
        }
    }

    private void drain() {
        boolean emptied = false;
        try {
            while (true) {
                Entry next;
                synchronized (this) {
                    next = tasks.peek();
                    if (next == null) {
                        draining = false;
                        emptied = true;
                        return;
                    }
                }
                try {
                    next.task().run();
                } catch (Exception e) {
                    // The tasks submitted by the Dispatcher already handle their own errors, so this is unexpected.
                    // Log it through the module logger and keep draining: one failed task must not block the rest
                    // of the connection.
                    log.error("Error while dispatching TCP callback", e);
                } finally {
                    completeHead();
                }
            }
        } finally {
            if (!emptied) {
                // An Error escaped the loop. The task that failed has already been removed, so a new drain loop makes
                // progress. Restart it if tasks are still queued: for a closed connection no later submit would
                // start it, and a queued onClose would never run. The check and the restart are done under the lock,
                // so that two drain loops never run at the same time.
                boolean restart;
                synchronized (this) {
                    restart = !tasks.isEmpty();
                    draining = restart;
                }
                if (restart) {
                    Thread.startVirtualThread(this::drain);
                }
            }
        }
    }

    /**
     * Removes the task that has just run and releases its bytes. Only the drain loop removes tasks, so the head is
     * the task that has just run. The bytes stay counted until the task has completed, because it still holds them.
     */
    private void completeHead() {
        boolean reachedLowWater = false;
        synchronized (this) {
            Entry finished = tasks.poll();
            if (finished != null) {
                pendingWeight -= finished.weight();
            }
            if (paused && pendingWeight <= lowWaterMark) {
                paused = false;
                reachedLowWater = true;
            }
        }
        if (reachedLowWater) {
            runCallback(onLowWater);
        }
    }

    private static void runCallback(Runnable callback) {
        try {
            callback.run();
        } catch (Exception e) {
            // A failing callback (for example, the event loop was already shut down) must not stop the queue.
            log.error("Error while applying back-pressure on a TCP connection", e);
        }
    }
}
