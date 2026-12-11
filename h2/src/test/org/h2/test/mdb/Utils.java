/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.test.mdb;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

public final class Utils {

    private static final AtomicLong concId = new AtomicLong();
    private static final AtomicLong serlId = new AtomicLong();

    private static final ThreadFactory concTf = r -> {
        String s = "h2mdb-test-c" + concId.getAndIncrement();
        Thread t = new Thread(r, s);
        t.setDaemon(true);
        return t;
    };

    private static final ThreadFactory serlTf = r -> {
        String s = "h2mdb-test-s"+ serlId.getAndIncrement();
        Thread t = new Thread(r, s);
        t.setDaemon(true);
        return t;
    };

    static final ExecutorService concExecutor = Executors.newFixedThreadPool(10, concTf);
    static final ExecutorService serlExecutor = Executors.newFixedThreadPool(1, serlTf);

    private Utils() {
        // NOOP
    }

    public static CompletableFuture<Void> concRunAsync(Runnable r) {
        return CompletableFuture.runAsync(r, Utils.concExecutor);
    }

    public static <T> CompletableFuture<T> concSupplyAsync(Supplier<T> s) {
        return CompletableFuture.supplyAsync(s, Utils.concExecutor);
    }

    public static <V> CompletableFuture<V> concCallAsync(Callable<V> c) {
        return concSupplyAsync(() -> {
            try {
                return c.call();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    public static CompletableFuture<Void> serlRunAsync(Runnable r) {
        return CompletableFuture.runAsync(r, Utils.serlExecutor);
    }

    public static <T> CompletableFuture<T> serlSupplyAsync(Supplier<T> s) {
        return CompletableFuture.supplyAsync(s, Utils.serlExecutor);
    }

}
