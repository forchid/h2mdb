/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.store;

import org.h2.mdbstore.MDBStore;
import org.h2.test.mdb.TestMDBBase;
import org.h2.test.mdb.Utils;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

/**
 * Test the LMDB txn isolation level.
 */
public class TestMDBTxIsolation extends TestMDBBase {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        org.h2.test.TestBase test = org.h2.test.TestBase.createCaller().init();
        test.config.traceTest = true;
        test.testFromMain();
    }

    @Override
    public void test() throws Exception {
        if (config.networked) {
            return;
        }

        testReadCommitted();
        testRepeatableRead();
        testSerializable();
    }

    private void testReadCommitted() {
        String fileName = prepareFile();
        try (MDBStore store = MDBStore.open(fileName)) {
            Map<Integer, String> map = store.openMap("test");
            assertNull(map.get(1));
            map.put(1, "hi");
            assertEquals("hi", map.get(1));
            store.commit();
            assertEquals("hi", map.get(1));

            map.put(1, "Hello");
            assertEquals("Hello", map.get(1));
            store.commit();
            assertEquals("Hello", map.get(1));

            String value = map.remove(1);
            assertEquals("Hello", value);
            assertNull(map.get(1));
            store.rollback();
            assertEquals("Hello", map.get(1));
        }
    }

    private void testRepeatableRead() throws Exception {
        for (int i = 0; i < 5; i++) {
            String fileName = prepareFile();
            try (MDBStore store = MDBStore.open(fileName)) {
                Map<Integer, String> map = store.openMap("test");
                assertNull(map.get(1));
                map.put(1, "hi");
                assertEquals("hi", map.get(1));
                store.commit();
                assertEquals("hi", map.get(1));

                CountDownLatch startReadSignal = new CountDownLatch(1);
                CountDownLatch repeatableReadSignal = new CountDownLatch(1);
                CountDownLatch commitSignal = new CountDownLatch(1);
                CompletableFuture<Void> f = Utils.concRunAsync(() -> store.executeRead(() -> {
                    try {
                        startReadSignal.await();
                        assertEquals("hi", map.get(1));
                        commitSignal.countDown();
                        repeatableReadSignal.await();
                        assertEquals("hi", map.get(1));
                    } catch (InterruptedException ignore) {
                        Thread.currentThread().interrupt();
                    }
                }));

                map.put(1, "Hello");
                assertEquals("Hello", map.get(1));
                startReadSignal.countDown();
                commitSignal.await();
                store.commit();
                assertEquals("Hello", map.get(1));
                repeatableReadSignal.countDown();

                f.join();
            }
        }
    }

    private void testSerializable() throws Exception {
        for (int i = 0; i < 10; i++) {
            String fileName = prepareFile();
            try (MDBStore store = MDBStore.open(fileName)) {
                Map<Integer, String> map = store.openMap("test");
                assertNull(map.get(1));
                map.put(1, "hi");
                assertEquals("hi", map.get(1));
                store.commit();
                assertEquals("hi", map.get(1));

                CountDownLatch commitSignal = new CountDownLatch(2);
                CountDownLatch repeatableReadSignal = new CountDownLatch(1);
                CompletableFuture<Void> f1 = Utils.concRunAsync(() -> store.executeRead(() -> {
                    try {
                        assertEquals("hi", map.get(1));
                        assertEquals(1, map.size());
                        commitSignal.countDown();
                        repeatableReadSignal.await();
                        assertEquals("hi", map.get(1));
                        assertEquals(1, map.size());
                    } catch (InterruptedException ignore) {
                        Thread.currentThread().interrupt();
                    }
                }));

                map.put(1, "Hello");
                assertEquals("Hello", map.get(1));
                map.put(2, "World");
                assertEquals(2, map.size());
                CountDownLatch startSignal = new CountDownLatch(1);
                CompletableFuture<Void> f2 = Utils.concRunAsync(() -> store.executeRead(() -> {
                    try {
                        startSignal.await();
                        assertEquals("hi", map.get(1));
                        assertEquals(1, map.size());
                        commitSignal.countDown();
                        repeatableReadSignal.await();
                        assertEquals("hi", map.get(1));
                        assertEquals(1, map.size());
                    } catch (InterruptedException ignore) {
                        Thread.currentThread().interrupt();
                    }
                }));

                startSignal.countDown();
                commitSignal.await();
                store.commit();
                assertEquals("Hello", map.get(1));
                assertEquals("World", map.get(2));
                assertEquals(2, map.size());
                repeatableReadSignal.countDown();

                f2.join();
                f1.join();
            }
        }
    }

}
