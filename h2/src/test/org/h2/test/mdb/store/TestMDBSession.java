/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.store;

import org.h2.mdbstore.*;
import org.h2.mvstore.type.DataType;
import org.h2.mvstore.type.ObjectDataType;
import org.h2.mvstore.type.StringDataType;
import org.h2.store.fs.FileUtils;
import org.h2.test.mdb.TestMDBBase;
import org.h2.test.mdb.Utils;
import org.h2.test.store.RowDataType;
import org.h2.util.IOUtils;
import org.lmdbjava.Dbi;
import org.lmdbjava.LmdbException;

import java.io.File;
import java.util.*;
import java.util.Map.Entry;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.h2.util.Utils.startVirtualThread;

/**
 * Tests the MDBSession.
 */
public class TestMDBSession extends TestMDBBase {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        org.h2.test.TestBase test = org.h2.test.TestBase.createCaller().init();
        test.config.traceTest = true;
        test.config.big = a.length > 0 && "big".equalsIgnoreCase(a[0]);
        test.testFromMain();
    }

    @Override
    public boolean isEnabled() {
        return !config.networked && !config.lazy;
    }

    @Override
    public void test() throws Exception {
        testDeadlockCheck1();
        testDeadlockCheck2();

        testRemoveMapCommit();
        testRemoveMapRollback();
        testVolatileMap();
        testVolatileMapRollback();
        testEntrySet();
        testRemoveMap();
        testRollback();
        testIsEmpty();
        testCompactFully();
        testAtomicOperations();
        testRecreateMap();
        testCustomMapType();
        testConcurrentOpen();
        testConcurrentOpenMap();
        testOpenEmptyVolatileMap();
        testOpenNotEmptyVolatileMap();
        testCursor();
        testCursorReverse();
        testMinMaxNextKey();
        testObjects();
        testExample();
        testExampleMvcc();
        testOpenStoreCloseLoop();
        testFastDelete();
        testInMemory();
        testLargeImport();
        testBtreeStore();
        testRandom();
        testKeyValueClasses();
        testIterate();
        testIterateReverse();
        testCloseTwice();
        testSimple();
        testSavepoint(0);
        testSavepoint(1);
        testSavepoint(10);
        testWriteThreadAliveWhenError();

        testVirtualThread();

        // longer running tests
        testLargerThan2G();
    }

    private void testDeadlockCheck1() {
        String fileName = prepareFile("testDeadlock1");
        try (MDBStore store = MDBStore.open(fileName);
             MDBSession s = store.openSession(false)) {
            Map<Integer, String> map = s.openMap("test");
            map.put(1, "Hello");
            s.commit();

            // Start a new writer tx.
            map.put(2, "World");
            // Open readOnly tx ok in the current thread.
            try (MDBSession reader = store.openSession(true)) {
                Map<Integer, String> map2 = reader.openMap("test");
                assertEquals("Hello", map2.get(1));
            }

            // Start another new writer tx in the current thread!
            // Deadlock will happen.
            try (MDBSession writer = store.openSession(false)) {
                try {
                    writer.openMap("test");
                    fail();
                } catch (MDBStore.StoreDeadlockException ignore) {
                    // NOOP
                }
            }
        }
    }

    private void testDeadlockCheck2() {
        String fileName = prepareFile("testDeadlock2");
        try (MDBStore store = MDBStore.open(fileName);
             MDBSession s = store.openSession(false)) {
            Map<Integer, String> map = s.openMap("test");
            map.put(1, "Hello");
            // Not commit or rollback the new map opener, then
            // deadlock will happen in the readOnly session.
            try (MDBSession reader = store.openSession(true)) {
                try {
                    reader.openMap("test");
                    fail();
                } catch (MDBStore.StoreDeadlockException ignore) {
                    // Expected
                }
            }

            // Deadlock will happen in the readWrite session.
            try (MDBSession writer = store.openSession(false)) {
                try {
                    writer.openMap("test");
                    fail();
                } catch (MDBStore.StoreDeadlockException ignore) {
                    // Expected
                }
            }
        }
    }

    private void testSavepoint(int level) {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testSavepoint");
        try (MDBStore store = MDBStore.open(fileName);
            MDBSession session = store.openSession()) {
            int v = 2;
            Map<Integer, Integer> map = session.openMap("test");
            map.put(1, 2);
            long sp = session.setSavepoint();
            int i = 0;
            do {
                assertEquals((Integer) v, map.get(1));
                map.put(1, ++v);
                assertEquals((Integer) v, map.get(1));
                session.setSavepoint();
            } while (i++ < level);
            session.rollbackToSavepoint(sp);
            assertEquals((Integer) 2, map.get(1), "(level "+ level + ")");
            session.rollback();
        }

        try (MDBStore store = MDBStore.open(fileName);
             MDBSession session = store.openSession()) {
            int v = 2;
            Map<Integer, Integer> map = session.openMap("test");
            map.put(1, 2);
            session.setSavepoint();
            int i = 0;
            do {
                assertEquals((Integer) v, map.get(1));
                map.put(1, ++v);
                assertEquals((Integer) v, map.get(1));
                session.setSavepoint();
            } while (i++ < level);
            session.commit();
            assertEquals((Integer) v, map.get(1));
        }
    }

    private void testRemoveMapCommit() {
        Consumer<MDBSession> testIt = session -> {
            MDBMap<String, String> map = session.openMap("test");
            assertTrue(session.hasMap("test"));
            map.put("1", "Hello");
            session.commit();
            session.removeMap(map);
            assertFalse(session.hasMap("test"));
            session.commit();
            assertFalse(session.hasMap("test"));
            map = session.openMap("test");
            // The data was deleted.
            assertNull(map.get("1"));
        };

        if (config.memory) {
            try (MDBStore store = MDBStore.open();
                MDBSession session = store.openSession()) {
                testIt.accept(session);
            }
        } else {
            String fileName = prepareFile();
            try (MDBStore store = MDBStore.open(fileName);
                 MDBSession session = store.openSession()) {
                testIt.accept(session);
            }
        }
    }

    private void testRemoveMapRollback() {
        Consumer<MDBSession> testIt = session -> {
            MDBMap<String, String> map = session.openMap("test");
            assertTrue(session.hasMap("test"));
            map.put("1", "Hello");
            session.commit();
            session.removeMap(map);
            assertFalse(session.hasMap("test"));
            session.rollback();
            assertTrue(session.hasMap("test"));
            map = session.openMap("test");
            // The data will get back alive.
            assertEquals("Hello", map.get("1"));
        };

        if (config.memory) {
            try (MDBStore store = MDBStore.open();
                 MDBSession session = store.openSession()) {
                testIt.accept(session);
            }
        } else {
            String fileName = prepareFile();
            try (MDBStore store = MDBStore.open(fileName);
                 MDBSession session = store.openSession()) {
                testIt.accept(session);
            }
        }
    }

    private void testVolatileMap() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        String mapName = "test";

        try (MDBStore store = MDBStore.open(fileName);
            MDBSession session = store.openSession()) {
            MDBMap<String, String> map = session.openMap(mapName);
            assertFalse(map.isVolatile());
            map.setVolatile(true);
            assertTrue(map.isVolatile());
            map.put("1", "Hello");
            assertEquals("Hello", map.get("1"));
            assertEquals(1, map.size());
            session.commit();
        }

        try (MDBStore store = MDBStore.open(fileName);
             MDBSession session = store.openSession()) {
            {
                assertTrue(session.hasMap(mapName));
                MDBMap<String, String> map = session.openMap(mapName);
                assertTrue(map.isVolatile());
                assertNull(map.get("1"));
                assertEquals(0, map.size());

                map.setVolatile(false);
                map.put("1", "Hello");
                assertEquals("Hello", map.get("1"));
                assertEquals(1, map.size());
                session.commit();
            }

            store.executeRead(() -> {
                assertTrue(store.hasMap(mapName));
                MDBMap<String, String> map = store.getMap(mapName);
                assertFalse(map.isVolatile());
                assertEquals("Hello", map.get("1"));
                assertEquals(1, map.size());
            });
        }

        try (MDBStore store = MDBStore.open(fileName);
             MDBSession session = store.openSession()) {
            assertTrue(session.hasMap(mapName));
            MDBMap<String, String> map = session.openMap(mapName);
            assertFalse(map.isVolatile());
            assertEquals("Hello", map.get("1"));
            assertEquals(1, map.size());
        }
    }

    private void testVolatileMapRollback() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        String mapName = "test";

        // 1. volatile -> non-volatile
        try (MDBStore store = MDBStore.open(fileName);
            MDBSession session = store.openSession()) {
            MDBMap<String, String> map = session.openMap(mapName);
            assertFalse(map.isVolatile());
            map.setVolatile(true);
            assertTrue(map.isVolatile());
            map.put("1", "Hello");
            assertEquals("Hello", map.get("1"));
            assertEquals(1, map.size());
            session.commit();

            map = session.getMap(mapName);
            assertTrue(map.isVolatile());
            map.setVolatile(false);
            assertFalse(map.isVolatile());
            map.put("1", "World");
            assertEquals("World", map.get("1"));
            assertEquals(1, map.size());
            session.rollback();

            assertEquals("Hello", map.get("1"));
            assertEquals(1, map.size());
            assertTrue(map.isVolatile());
            session.rollback();
        }

        // 2. non-volatile -> volatile
        try (MDBStore store = MDBStore.open(fileName);
             MDBSession session = store.openSession()) {
            MDBMap<String, String> map = session.openMap(mapName);
            assertTrue(map.isVolatile());
            map.setVolatile(false);
            assertFalse(map.isVolatile());
            map.put("1", "Hello");
            assertEquals("Hello", map.get("1"));
            assertEquals(1, map.size());
            session.commit();

            map = session.getMap(mapName);
            assertFalse(map.isVolatile());
            map.setVolatile(true);
            assertTrue(map.isVolatile());
            map.put("1", "World");
            assertEquals("World", map.get("1"));
            assertEquals(1, map.size());
            session.rollback();

            assertEquals("Hello", map.get("1"));
            assertEquals(1, map.size());
            assertFalse(map.isVolatile());
        }
    }

    private void testEntrySet() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> map = session.openMap("data");
            for (int i = 0; i < 20; i++) {
                map.put(i, i * 10);
            }
            int next = 0;
            for (Entry<Integer, Integer> e : map.entrySet()) {
                assertEquals(next, e.getKey().intValue());
                assertEquals(next * 10, e.getValue().intValue());
                next++;
            }
        }
    }

    private void testRemoveMap() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> map = session.openMap("data");
            map.put(1, 1);
            assertEquals(1, map.get(1).intValue());
            session.commit();

            session.removeMap(map);
            session.commit();

            map = session.openMap("data");
            assertTrue(map.isEmpty());
            map.put(2, 2);
        }
    }

    private void testIsEmpty() {
        if (!config.memory) {
            return;
        }

        try (MDBStore s = MDBStore.open();
             MDBSession session = s.openSession()) {
            Map<Integer, byte[]> m = session.openMap("data");
            m.put(1, new byte[50]);
            m.put(2, new byte[50]);
            m.put(3, new byte[50]);
            m.remove(1);
            m.remove(2);
            m.remove(3);
            assertEquals(0, m.size());
            assertTrue(m.isEmpty());
        }
    }

    private void testCompactFully() {
        if (config.memory) {
            return;
        }

        String fileName = getBaseDir() + "/" + getTestName();
        FileUtils.delete(fileName);
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m;
            for (int i = 0; i < 100; i++) {
                m = session.openMap("data" + i);
                m.put(0, "Hello World");
                session.commit();
            }
            for (int i = 0; i < 100; i += 2) {
                m = session.openMap("data" + i);
                session.removeMap(m);
                session.commit();
            }
            File file = new File(fileName);
            long sizeOld = file.length();
            s.close(10);
            long sizeNew = file.length();
            assertTrue("old: " + sizeOld + " new: " + sizeNew,
                    sizeNew > 0 && sizeNew < sizeOld);
        }
    }

    private void testAtomicOperations() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, byte[]> m = session.openMap("data");

            // putIfAbsent
            assertNull(m.putIfAbsent(1, new byte[1]));
            assertEquals(1, m.putIfAbsent(1, new byte[2]).length);
            assertEquals(1, m.get(1).length);

            // replace
            assertNull(m.replace(2, new byte[2]));
            assertNull(m.get(2));
            assertEquals(1, m.replace(1, new byte[2]).length);
            assertEquals(2, m.replace(1, new byte[3]).length);
            assertEquals(3, m.replace(1, new byte[1]).length);

            // replace with oldValue
            assertFalse(m.replace(1, new byte[2], new byte[10]));
            assertTrue(m.replace(1, new byte[1], new byte[2]));
            assertTrue(m.replace(1, new byte[2], new byte[1]));

            // remove
            assertFalse(m.remove(2, new byte[1]));
            assertFalse(m.remove(2, new byte[2]));
            assertFalse(m.remove(1, new byte[] {0, 1}));
            assertFalse(m.remove(1, new byte[2]));
            assertTrue(m.remove(1, new byte[1]));
            assertFalse(m.remove(1, new byte[1]));
        }
        FileUtils.delete(fileName);
    }

    private void testRecreateMap() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> m = session.openMap("test");
            m.put(1, 1);
            session.commit();
            session.removeMap(m);
            session.commit();
        }
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> m = session.openMap("test");
            assertNull(m.get(1));
        }
    }

    private void testCustomMapType() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            Map<Long, Long> seq = session.openMap("data", new SeqMap.Builder());
            StringBuilder buff = new StringBuilder();
            for (long x : seq.keySet()) {
                buff.append(x).append(';');
            }
            assertEquals("1;2;3;4;5;6;7;8;9;10;", buff.toString());
        }
    }

    private void testConcurrentOpen() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        String mapName = "test", volatileName = "test-v";
        for (boolean readOnly: new boolean[] {false, true, true, false}){
            AtomicInteger counter = new AtomicInteger();
            CountDownLatch startSignal = new CountDownLatch(1);
            CountDownLatch stopSignal = new CountDownLatch(3);
            Supplier<Exception> openMap = () -> {
                try {
                    startSignal.await();
                    try (MDBStore s = readOnly? MDBStore.openRead(fileName):
                                                MDBStore.open(fileName);
                        MDBSession session = s.openSession()) {
                        counter.incrementAndGet();
                        session.openMap(mapName);
                        session.commit();
                        stopSignal.await();
                    }
                } catch (InterruptedException ignore) {
                    Thread.currentThread().interrupt();
                    stopSignal.countDown();
                } catch (Exception e) {
                    stopSignal.countDown();
                    return e;
                }
                return null;
            };
            CompletableFuture<Exception> f1 = Utils.concSupplyAsync(openMap);
            CompletableFuture<Exception> f2 = Utils.concSupplyAsync(openMap);
            CompletableFuture<Exception> f3 = Utils.concSupplyAsync(openMap);
            startSignal.countDown();
            Exception e = openMap.get();
            assertTrue(e == null || e instanceof LmdbException);
            e = f1.join();
            assertTrue(e == null || e instanceof LmdbException);
            e = f2.join();
            assertTrue(e == null || e instanceof LmdbException);
            e = f3.join();
            assertTrue(e == null || e instanceof LmdbException);
            assertEquals(1, counter.get());
        }

        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            assertThrows(LmdbException.class,
                    () -> MDBStore.open(fileName).close());
            assertThrows(LmdbException.class,
                    () -> MDBStore.openRead(fileName).close());
            assertFalse(s.isReadOnly());
            Map<Integer, String> m = session.openMap(mapName);
            m.put(1, "Hello");
            assertEquals("Hello", m.get(1));

            MDBMap<String, Integer> v = session.openMap(volatileName);
            v.setVolatile(true);
            v.put("Hello", 1);
            assertEquals((Integer) 1, v.get("Hello"));
            session.commit();
        }

        try (MDBStore s = MDBStore.openRead(fileName);
             MDBSession session = s.openSession()) {
            assertTrue(session.isReadOnly());
            Map<Integer, String> m = session.openMap(mapName);
            assertEquals("Hello", m.get(1));
            assertNull(m.get(2));

            MDBMap<String, Integer> v = session.openMap(volatileName);
            assertTrue(v.isVolatile());
            assertNull(v.get("Hello"));
            assertTrue(v.equals(session.openMap(volatileName)));
            session.commit();

            assertFalse(v.equals(session.openMap(volatileName)));
            session.rollback();

            Utils.concRunAsync(() -> {
                try (MDBSession sess = s.openSession(true)) {
                    MDBMap<String, Integer> v2 = sess.openMap(volatileName);
                    assertTrue(v2.isVolatile());
                    assertNull(v2.get("Hello"));
                    assertFalse(v.equals(v2));
                }
            }).join();
        }
    }

    private void testConcurrentOpenMap() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testConcurrentOpenMap");
        String mapName = "test";
        AtomicInteger counter = new AtomicInteger();

        for (boolean readOnly : new boolean[]{false, true, true, false}) {
            try (MDBStore s = readOnly? MDBStore.openRead(fileName):
                                        MDBStore.open(fileName)) {
                CountDownLatch startSignal = new CountDownLatch(1);
                AtomicInteger writeToRead = new AtomicInteger();
                Supplier<MDBMap<Integer, String>> openMap = () -> {
                    MDBMap<Integer, String> m = null;
                    MDBSession session = null;
                    try {
                        startSignal.await();

                        if (!s.isReadOnly() && writeToRead.compareAndSet(1, 2)) {
                            // Give a read txn in readwrite store.
                            session = s.openSession(true);
                        } else {
                            session = s.openSession();
                        }
                        writeToRead.compareAndSet(0, 1);

                        m = session.openMap(mapName);
                        int n = 10;
                        for (int i = 0; i < n; i++) {
                            MDBMap<Integer, String> mi = session.openMap(mapName + "-"+ i);
                            assertEquals(mapName+ "-"+ i, mi.getName());
                            if (counter.compareAndSet(0, 2)) {
                                // The 1st thread only creates 2 maps, and
                                // the rest created by others.
                                break;
                            }
                            if (counter.compareAndSet(2, 3)) {
                                // The 2nd thread only creates 1 map, and
                                // the rest created by others.
                                break;
                            }
                            if (!counter.compareAndSet(n + 1, n + 1)) {
                                counter.incrementAndGet();
                                session.commit();
                            }
                        }
                        session.commit();
                    } catch (InterruptedException ignore) {
                        Thread.currentThread().interrupt();
                    } catch (Exception e) {
                        assertTrue(e instanceof Dbi.KeyNotFoundException);
                    } finally {
                        IOUtils.closeSilently(session);
                    }

                    return m;
                };
                CompletableFuture<MDBMap<Integer, String>> f1 = Utils.concSupplyAsync(openMap);
                CompletableFuture<MDBMap<Integer, String>> f2 = Utils.concSupplyAsync(openMap);
                CompletableFuture<MDBMap<Integer, String>> f3 = Utils.concSupplyAsync(openMap);
                startSignal.countDown();
                MDBMap<Integer, String> m = openMap.get();
                assertNotNull(m);
                assertTrue(m == null || f1.join() == null || m.equals(f1.join()));
                assertTrue(m == null || f2.join() == null || m.equals(f2.join()));
                assertTrue(m == null || f3.join() == null || m.equals(f3.join()));
                assertEquals(11, counter.get());
            }
        }
    }

    private void testOpenEmptyVolatileMap() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        String volatileName = "test-v";
        // Init the volatile map
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap(volatileName);
            assertFalse(map.isVolatile());
            map.setVolatile(true);
            assertTrue(map.isEmpty());
            session.commit();

            CompletableFuture<Void> f = Utils.concRunAsync(()-> {
                try (MDBSession sess = s.openSession(true)) {
                    MDBMap<Integer, String> map2 = sess.openMap(volatileName);
                    assertTrue(map.equals(map2));
                    assertTrue(map.isEmpty());
                    sess.rollback();
                }
            });
            f.join();
        }

        // Open it in read-only txn.
        try (MDBStore s = MDBStore.openRead(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap(volatileName);
            assertTrue(map.isVolatile());
            assertTrue(map.isEmpty());
            session.commit();

            CompletableFuture<Void> f = Utils.concRunAsync(()-> {
                try (MDBSession sess = s.openSession(true)) {
                    MDBMap<Integer, String> map2 = sess.openMap(volatileName);
                    assertTrue(map.equals(map2));
                    assertTrue(map.isEmpty());
                    sess.rollback();
                }
            });
            f.join();
        }

        // Open it in read-write txn.
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap(volatileName);
            assertTrue(map.isVolatile());
            assertTrue(map.isEmpty());
            session.commit();

            CompletableFuture<Void> f = Utils.concRunAsync(()-> {
                try (MDBSession sess = s.openSession(false)) {
                    MDBMap<Integer, String> map2 = sess.openMap(volatileName);
                    assertTrue(map.equals(map2));
                    assertTrue(map2.isEmpty());
                    sess.rollback();
                }
            });
            f.join();
        }
    }

    private void testOpenNotEmptyVolatileMap() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        String volatileName = "test-v";
        // Init the volatile map
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap(volatileName);
            assertFalse(map.isVolatile());
            map.setVolatile(true);
            map.put(1, "hi");
            assertEquals("hi", map.get(1));
            session.commit();

            CompletableFuture<Void> f = Utils.concRunAsync(()-> {
                try (MDBSession sess = s.openSession(true)) {
                    MDBMap<Integer, String> map2 = sess.openMap(volatileName);
                    assertTrue(map.equals(map2));
                    assertEquals("hi", map2.get(1));
                    sess.rollback();
                }
            });
            f.join();
        }

        // Open it in read-only txn.
        try (MDBStore s = MDBStore.openRead(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap(volatileName);
            assertTrue(map.isVolatile());
            assertNull(map.get(1));
            session.commit();

            CompletableFuture<Void> f = Utils.concRunAsync(()-> {
                try (MDBSession sess = s.openSession(true)) {
                    MDBMap<Integer, String> map2 = sess.openMap(volatileName);
                    assertFalse(map.equals(map2));
                    assertNull(map2.get(1));
                    sess.rollback();
                }
            });
            f.join();
        }

        // Open it in read-write txn.
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap(volatileName);
            assertTrue(map.isVolatile());
            assertNull(map.get(1));
            session.commit();

            CompletableFuture<Void> f = Utils.concRunAsync(()-> {
                try (MDBSession sess = s.openSession(false)) {
                    MDBMap<Integer, String> map2 = sess.openMap(volatileName);
                    assertTrue(map.equals(map2));
                    assertNull(map2.get(1));
                    sess.rollback();
                }
            });
            f.join();
        }
    }

    private void testCursor() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testCursor");
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> map = session.openMap("test");
            for (int i = 0; i < 100; i += 2) {
                map.put(i, 10 * i);
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(0, 51)) {
                for (int i = 0; i < 51; i += 2) {
                    assertEquals(i, c.next().intValue());
                    assertEquals((Integer) (10 * i), c.getValue());
                }
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(50)) {
                for (int i = 50; i < 100; i += 2) {
                    assertEquals(i, c.next().intValue());
                    assertEquals((Integer) (10 * i), c.getValue());
                }
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(50, 51)) {
                for (int i = 50; i < 51; i += 2) {
                    assertEquals(i, c.next().intValue());
                    assertEquals((Integer) (10 * i), c.getValue());
                }
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(0)) {
                assertEquals(0, c.next().intValue());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(99)) {
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(99, 100)) {
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(50, 0)) {
                assertFalse(c.hasNext());
            }

            assertEquals(12, map.keyList().indexOf(24));
            assertEquals(24, map.keyList().get(12).intValue());
            assertEquals(-12, map.keyList().indexOf(25));
            assertEquals(0, map.keyList().indexOf(0));
            assertEquals(-1, map.keyList().indexOf(-2));
            assertEquals(-49, map.keyList().indexOf(100));
            assertEquals(map.size(), map.keyList().size());
        }
    }

    private void testCursorReverse() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testCursorReverse");
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> map = session.openMap("test");
            for (int i = 0; i < 100; i += 2) {
                map.put(i, 10 * i);
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(
                    50, null, true)) {
                for (int i = 50; i >= 0; i -= 2) {
                    assertTrue(c.hasNext());
                    assertEquals(i, c.next().intValue());
                }
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(
                    100, 0, true)) {
                for (int i = 100; i > 0; i -= 2) {
                    assertTrue(c.hasNext());
                    assertEquals(i - 2, c.next().intValue());
                }
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(
                    0, 100, true)) {
                assertFalse(c.hasNext());
            }

            try (MDBCursor<Integer, Integer> c = map.cursor(
                    0, 0, true)) {
                for (int i = 0; i >= 0; i -= 2) {
                    assertTrue(c.hasNext());
                    assertEquals(i, c.next().intValue());
                }
                assertFalse(c.hasNext());
            }
        }
    }

    private void testMinMaxNextKey() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testMinMaxNextKey");
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> map = session.openMap("test");
            map.put(10, 100);
            map.put(20, 200);

            assertEquals(10, map.firstKey().intValue());
            assertEquals(20, map.lastKey().intValue());

            assertEquals(20, map.ceilingKey(15).intValue());
            assertEquals(20, map.ceilingKey(20).intValue());
            assertEquals(10, map.floorKey(15).intValue());
            assertEquals(10, map.floorKey(10).intValue());
            assertEquals(20, map.higherKey(10).intValue());
            assertEquals(10, map.lowerKey(20).intValue());

            assertEquals(10, map.ceilingKey(null).intValue());
            assertEquals(10, map.higherKey(null).intValue());
            assertNull(map.lowerKey(null));
            assertNull(map.floorKey(null));
        }

        for (int i = 3; i < 20; i++) {
            try (MDBStore s = MDBStore.open(fileName);
                 MDBSession session = s.openSession()) {
                MDBMap<Integer, Integer> map = session.openMap("test");
                for (int j = 3; j < i; j++) {
                    map.put(j * 2, j * 20);
                }
                if (i == 3) {
                    assertNull(map.firstKey());
                    assertNull(map.lastKey());
                } else {
                    assertEquals(6, map.firstKey().intValue());
                    int max = (i - 1) * 2;
                    assertEquals(max, map.lastKey().intValue());

                    for (int j = 0; j < i * 2 + 2; j++) {
                        if (j > max) {
                            assertNull(map.ceilingKey(j));
                        } else {
                            int ceiling = Math.max((j + 1) / 2 * 2, 6);
                            assertEquals(ceiling, map.ceilingKey(j).intValue());
                        }

                        int floor = Math.min(max, Math.max(j / 2 * 2, 4));
                        if (floor < 6) {
                            assertNull(map.floorKey(j));
                        } else {
                            map.floorKey(j);
                        }

                        int lower = Math.min(max, Math.max((j - 1) / 2 * 2, 4));
                        if (lower < 6) {
                            assertNull(map.lowerKey(j));
                        } else {
                            assertEquals(lower, map.lowerKey(j).intValue());
                        }

                        int higher = Math.max((j + 2) / 2 * 2, 6);
                        if (higher > max) {
                            assertNull(map.higherKey(j));
                        } else {
                            assertEquals(higher, map.higherKey(j).intValue());
                        }
                    }
                }
            }
        }
    }

    private void testObjects() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testObjects");
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            Map<Object, Object> map = session.openMap("test");
            map.put(1, "Hello");
            map.put("2", 200);
            map.put(new Object[1], new Object[]{1, "2"});
            session.commit();
        }

        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            Map<Object, Object> map = session.openMap("test");
            assertEquals("Hello", map.get(1).toString());
            assertEquals(200, ((Integer) map.get("2")).intValue());
            Object[] x = (Object[]) map.get(new Object[1]);
            assertEquals(2, x.length);
            assertEquals(1, ((Integer) x[0]).intValue());
            assertEquals("2", (String) x[1]);
        }
    }

    private void testExample() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            // create/get the map named "data"
            MDBMap<Integer, String> map = session.openMap("data");

            // add and read some data
            map.put(1, "Hello World");
            // System.out.println(map.get(1));
            session.commit();
        }
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> map = session.openMap("data");
            assertEquals("Hello World", map.get(1));
        }
    }

    private void testExampleMvcc() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            // create/get the map named "data"
            MDBMap<Integer, String> map = session.openMap("data");

            // add some data
            map.put(1, "Hello");
            map.put(2, "World");

            // from now on, the old version is read-only
            session.commit();

            CountDownLatch startSignal = new CountDownLatch(1);
            CompletableFuture<Void> f = Utils.concRunAsync(() -> {
                try (MDBSession sess = s.openSession(true)) {
                    // waiting the new change.
                    startSignal.await();
                    MDBMap<Integer, String> map2 = sess.openMap("data");
                    // access the old data (before the new change commit)
                    // print the old version (can be done
                    // concurrently with further modifications)
                    // this will print "Hello" and "World":
                    // System.out.println(oldMap.get(1));
                    assertEquals("Hello", map2.get(1));
                    // System.out.println(oldMap.get(2));
                    assertEquals("World", map2.get(2));
                } catch (InterruptedException ignore) {
                    Thread.currentThread().interrupt();
                }
            });

            // more changes, in the new version
            // changes can be rolled back if required
            // changes always go into "head" (the newest version)
            map.put(1, "Hi");
            map.remove(2);
            startSignal.countDown();

            // print the newest version ("Hi")
            // System.out.println(map.get(1));
            f.join();
            assertEquals("Hi", map.get(1));
        }
    }

    private void testOpenStoreCloseLoop() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        for (int k = 0; k < 10; k++) {
            // long t = System.nanoTime();
            for (int j = 0; j < 5; j++) {
                try (MDBStore s = MDBStore.open(fileName);
                    MDBSession session = s.openSession()) {
                    Map<String, Integer> m = session.openMap("data");
                    for (int i = 0; i < 3; i++) {
                        Integer x = m.get("value");
                        m.put("value", x == null ? 0 : x + 1);
                        session.commit();
                    }
                }
            }
            // System.out.println("open/close: " +
            //        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t));
            // System.out.println("size: " + FileUtils.size(fileName));
        }
    }

    private void testFastDelete() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            for (int i = 0; i < 1000; i++) {
                m.put(i, "Hello World");
                assertEquals(i + 1, m.size());
            }
            assertEquals(1000, m.size());
            session.commit();
            assertEquals(1000, m.size());
        }

        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            assertEquals(1000, m.size());
            m.clear();
            assertEquals(0, m.size());
            session.commit();
        }
        try (MDBStore s = MDBStore.openRead(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            assertEquals(0, m.size());
            session.commit();
        }
    }

    private void testRollback() {
        if (!config.memory) {
            return;
        }

        try (MDBStore s = MDBStore.open();
             MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> m = session.openMap("m");
            m.put(1, -1);
            session.commit();
            for (int i = 0; i < 10; i++) {
                m.put(1, i);
                session.rollback();
                assertEquals(i - 1, m.get(1).intValue());
                m.put(1, i);
                session.commit();
            }
        }
    }

    private void testInMemory() {
        if (!config.memory) {
            return;
        }

        for (int j = 0; j < 1; j++) {
            try (MDBStore s = MDBStore.open();
                MDBSession session = s.openSession()) {
                int len = 100;
                // TreeMap<Integer, String> m = new TreeMap<Integer, String>();
                // HashMap<Integer, String> m = New.hashMap();
                MDBMap<Integer, String> m = session.openMap("data");
                for (int i = 0; i < len; i++) {
                    assertNull(m.put(i, "Hello World"));
                }
                for (int i = 0; i < len; i++) {
                    assertEquals("Hello World", m.get(i));
                }
                for (int i = 0; i < len; i++) {
                    assertEquals("Hello World", m.remove(i));
                }
                assertEquals(null, m.get(0));
                assertEquals(0, m.size());
            }
        }
    }

    private void testLargeImport() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile("testLargeImport");
        int len = 1000;
        for (int j = 0; j < 5; j++) {
            FileUtils.delete(fileName);
            try (MDBStore s = MDBStore.open(fileName);
                MDBSession session = s.openSession();) {
                MDBMap<Integer, Object[]> m = session.openMap("data",
                        new MDBMap.Builder<Integer, Object[]>()
                                .valueType(new RowDataType(new DataType[]{
                                        new ObjectDataType(),
                                        StringDataType.INSTANCE,
                                        StringDataType.INSTANCE})));

                // Profiler prof = new Profiler();
                // prof.startCollecting();
                // long t = System.nanoTime();
                for (int i = 0; i < len; ) {
                    Object[] o = new Object[3];
                    o[0] = i;
                    o[1] = "Hello World";
                    o[2] = "World";
                    m.put(i, o);
                    i++;
                    if (i % 10000 == 0) {
                        session.commit();
                    }
                }
            }
            // System.out.println(prof.getTop(5));
            // System.out.println("store time " +
            //         TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t));
            // System.out.println("store size " +
            //         FileUtils.size(fileName));
        }
    }

    private void testBtreeStore() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        MDBStore store = MDBStore.open(fileName);
        store.close();

        int count = 2000;
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            for (int i = 0; i < count; i++) {
                assertNull(m.put(i, "hello " + i));
                assertEquals("hello " + i, m.get(i));
            }
            session.commit();
            assertEquals("hello 0", m.remove(0));
            assertNull(m.get(0));
            for (int i = 1; i < count; i++) {
                assertEquals("hello " + i, m.get(i));
            }
            session.commit();
        }

        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            assertNull(m.get(0));
            for (int i = 1; i < count; i++) {
                assertEquals("hello " + i, m.get(i));
            }
            for (int i = 1; i < count; i++) {
                m.remove(i);
            }
            session.commit();
            assertNull(m.get(0));
            for (int i = 0; i < count; i++) {
                assertNull(m.get(i));
            }
        }
    }

    private void testRandom() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, Integer> m = session.openMap("data");
            TreeMap<Integer, Integer> map = new TreeMap<>();
            Random r = new Random(1);
            int operationCount = 1000;
            int maxValue = 30;
            Integer expected, got;
            for (int i = 0; i < operationCount; i++) {
                int k = r.nextInt(maxValue);
                int v = r.nextInt();
                boolean compareAll;
                switch (r.nextInt(3)) {
                    case 0:
                        log(i + ": put " + k + " = " + v);
                        expected = map.put(k, v);
                        got = m.put(k, v);
                        if (expected == null) {
                            assertNull(got);
                        } else {
                            assertEquals(expected, got);
                        }
                        compareAll = true;
                        break;
                    case 1:
                        log(i + ": remove " + k);
                        expected = map.remove(k);
                        got = m.remove(k);
                        if (expected == null) {
                            assertNull(got);
                        } else {
                            assertEquals(expected, got);
                        }
                        compareAll = true;
                        break;
                    default:
                        Integer a = map.get(k);
                        Integer b = m.get(k);
                        if (a == null || b == null) {
                            assertTrue(a == b);
                        } else {
                            assertEquals(a.intValue(), b.intValue());
                        }
                        compareAll = false;
                        break;
                }
                if (compareAll) {
                    try (MDBKeyCursor<Integer> it = m.keyIterator(null)) {
                        for (Integer integer : map.keySet()) {
                            assertTrue(it.hasNext());
                            expected = integer;
                            got = it.next();
                            assertEquals(expected, got);
                        }
                        assertFalse(it.hasNext());
                    }
                }
            }
        }
    }

    private void testKeyValueClasses() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> is = session.openMap("intString");
            is.put(1, "Hello");
            MDBMap<Integer, Integer> ii = session.openMap("intInt");
            ii.put(1, 10);
            MDBMap<String, Integer> si = session.openMap("stringInt");
            si.put("Test", 10);
            MDBMap<String, String> ss = session.openMap("stringString");
            ss.put("Hello", "World");
            session.commit();
        }

        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> is = session.openMap("intString");
            assertEquals("Hello", is.get(1));
            MDBMap<Integer, Integer> ii = session.openMap("intInt");
            assertEquals(10, ii.get(1).intValue());
            MDBMap<String, Integer> si = session.openMap("stringInt");
            assertEquals(10, si.get("Test").intValue());
            MDBMap<String, String> ss = session.openMap("stringString");
            assertEquals("World", ss.get("Hello"));
        }
    }

    private void testIterate() {
        if (config.memory) {
            return;
        }

        int size = config.big ? 1000 : 10;
        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            Iterator<Integer> it = m.keyIterator(null);
            assertFalse(it.hasNext());
            for (int i = 0; i < size; i++) {
                m.put(i, "hello " + i);
            }
            session.commit();
            it = m.keyIterator(null);
            it.next();
            assertThrows(UnsupportedOperationException.class, it).remove();

            it = m.keyIterator(null);
            for (int i = 0; i < size; i++) {
                assertTrue(it.hasNext());
                assertEquals(i, it.next().intValue());
            }
            assertFalse(it.hasNext());
            assertThrows(NoSuchElementException.class, it).next();
            for (int j = 1; j < size; j++) {
                it = m.keyIterator(j);
                for (int i = j; i < size; i++) {
                    assertTrue(it.hasNext());
                    assertEquals(i, it.next().intValue());
                }
                assertFalse(it.hasNext());
            }
        }
    }

    private void testIterateReverse() {
        if (config.memory) {
            return;
        }

        int size = config.big ? 1000 : 10;
        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            for (int i = 0; i < size; i++) {
                m.put(i, "hello " + i);
            }
            session.commit();
            Iterator<Integer> it = m.keyIteratorReverse(size - 1);
            it.next();
            assertThrows(UnsupportedOperationException.class, it).remove();

            it = m.keyIteratorReverse(size - 1);
            for (int i = size - 1; i >= 0; i--) {
                assertTrue(it.hasNext());
                assertEquals(i, it.next().intValue());
            }
            assertFalse(it.hasNext());
            assertThrows(NoSuchElementException.class, it).next();
            for (int j = 0; j < size - 1; j++) {
                it = m.keyIteratorReverse(j);
                for (int i = j; i >= 0; i--) {
                    assertTrue(it.hasNext());
                    assertEquals(i, it.next().intValue());
                }
                assertFalse(it.hasNext());
            }
        }
    }

    private void testCloseTwice() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        MDBStore s = MDBStore.open(fileName);
        MDBSession session = s.openSession();
        MDBMap<Integer, String> m = session.openMap("data");
        for (int i = 0; i < 3; i++) {
            m.put(i, "hello " + i);
        }
        // closing twice should be fine
        session.close();
        session.close();
        s.close();
    }

    private void testSimple() {
        if (config.memory) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore s = MDBStore.open(fileName);
            MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            for (int i = 0; i < 3; i++) {
                m.put(i, "hello " + i);
            }
            session.commit();
            assertEquals("hello 0", m.remove(0));

            assertNull(m.get(0));
            for (int i = 1; i < 3; i++) {
                assertEquals("hello " + i, m.get(i));
            }
            session.commit();
        }

        try (MDBStore s = MDBStore.open(fileName);
             MDBSession session = s.openSession()) {
            MDBMap<Integer, String> m = session.openMap("data");
            assertNull(m.get(0));
            for (int i = 1; i < 3; i++) {
                assertEquals("hello " + i, m.get(i));
            }
        }
    }

    private void testWriteThreadAliveWhenError() {
        String fileName = prepareFile();
        try (MDBStore store = MDBStore.open(fileName);
             MDBSession session = store.openSession()) {
            long sp = session.setSavepoint();
            String name = session.getWriteThread();
            try {
                session.rollbackToSavepoint(-1);
                fail();
            } catch (Throwable e) {
                // Trigger a new tx for getting the write thread info again.
                session.rollback();
                session.openMap("test-a");
                assertTrue(name != null);
                assertEquals(name, session.getWriteThread());
            }

            try {
                session.rollbackToSavepoint(sp);
                fail();
            } catch (Throwable e) {
                // Trigger a new tx for getting the write thread info again.
                session.rollback();
                session.openMap("test-b");
                assertTrue(name != null);
                assertEquals(name, session.getWriteThread());
            }
        }
    }

    private void testLargerThan2G() {
        if (!config.big) {
            return;
        }

        String fileName = prepareFile();
        MDBStore store = new MDBStore.Builder().noSync().fileName(fileName).open();
        try (MDBSession session = store.openSession()) {
            MDBMap<Integer, String> map = session.openMap("test");
            long last = System.nanoTime();
            String data = new String(new char[2500]).replace((char) 0, 'x');
            for (int i = 0;; i++) {
                map.put(i, data);
                if (i % 10000 == 0) {
                    session.commit();
                    long time = System.nanoTime();
                    if (time - last > TimeUnit.SECONDS.toNanos(2)) {
                        long mb = store.size() / 1024 / 1024;
                        trace(mb + "/4500");
                        if (mb > 4500) {
                            break;
                        }
                        last = time;
                    }
                }
            }
            session.commit();
        } finally {
            store.closeImmediately();
        }
        FileUtils.delete(fileName);
    }

    private void testVirtualThread() throws Exception {
        if (getJavaVersion() < 21) {
            return;
        }

        String fileName = prepareFile();
        try (MDBStore store = MDBStore.open(fileName)) {
            List<Thread> threads = new ArrayList<>();
            String valuePrefix = "Foo-foo-foo-foo-foo-foo-foo-foo-foo-foo-";
            int c = 100, b = 10;
            try {
                for (int i = 0; i < c; i++) {
                    int k = i;
                    Thread t = startVirtualThread(() -> {
                        try (MDBSession sess = store.openSession()) {
                            Map<Integer, String> map = sess.openMap("test");
                            int n = (k + 1) * b;
                            for (int j = k * b; j < n; j++) {
                                try {
                                    map.put(j, valuePrefix + j);
                                    assertEquals(valuePrefix + j, map.get(j));
                                } finally {
                                    sess.commit();
                                }
                            }
                        }
                    });
                    threads.add(t);
                }
            } finally {
                for (Thread t: threads) {
                    t.join();
                }
            }
            try (MDBSession sess = store.openSession()){
                Map<Integer, String> map = sess.openMap("test");
                assertEquals(c * b, map.size());
                sess.commit();
            }

            try {
                threads.clear();
                for (int i = 0; i < c; i++) {
                    int k = i;
                    Thread t = startVirtualThread(() -> {
                        try (MDBSession sess = store.openSession()) {
                            Map<Integer, String> map = sess.openMap("test");
                            int n = (k + 1) * b;
                            for (int j = k * b; j < n; j++) {
                                try {
                                    if (k % 3 == 0 || j % 5 == 0) {
                                        map.put(j, valuePrefix + j);
                                    }
                                    if (k % 6 == 0 || j % 10 == 0) {
                                        Thread.yield();
                                    }
                                    assertEquals(valuePrefix + j, map.get(j));
                                } finally {
                                    sess.commit();
                                }
                            }
                        }
                    });
                    threads.add(t);
                }
            } finally {
                for (Thread t: threads) {
                    t.join();
                }
            }
            try (MDBSession sess = store.openSession()) {
                Map<Integer, String> map = sess.openMap("test");
                assertEquals(c * b, map.size());
            }
        }
    }

    /**
     * Log the message.
     *
     * @param msg the message
     */
    @SuppressWarnings("unused")
    protected static void log(String msg) {
        // System.out.println(msg);
    }

}
