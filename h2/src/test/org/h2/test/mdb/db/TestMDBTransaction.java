/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.db;

import org.h2.api.ErrorCode;
import org.h2.engine.Constants;
import org.h2.test.TestBase;
import org.h2.test.mdb.TestMDBDb;
import org.h2.test.mdb.Utils;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

/**
 * Transactional tests, including transaction isolation tests, read write mode tests
 * and tests related to savepoints.
 */
public class TestMDBTransaction extends TestMDBDb {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase test = TestBase.createCaller().init();
        test.config.memory = false;
        test.config.networked = true;
        test.config.lazy = true;
        test.config.traceTest = false;
        test.testFromMain();
    }

    @Override
    public void test() throws Exception {
        testReadOnlyTransaction();
        testConcurrentReadOnlyTransaction();
        testConcurrentReadWriteTransaction();

        testClosingConnectionWithSessionTempTable();
        testClosingConnectionWithLockedTable();
        testConstraintCreationRollback();
        testCommitOnAutoCommitChange();
        testConcurrentSelectForUpdate();
        testRollback();
        testRollback2();
        testForUpdate();
        testForUpdate2();
        testForUpdate3();
        testForUpdate4();
        testUpdate();
        testMergeUsing();
        testDelete();
        testSetTransaction();
        testReferential();
        testSavepoint();
        testIsolation();
        testIsolationLevels();
        testIsolationLevelsCountAggregate();
        testIsolationLevelsMetadata();

        deleteDb("transaction");
    }

    private void testReadOnlyTransaction() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            assertFalse(conn.isReadOnly());
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int, va varchar)");

            conn.setReadOnly(true);
            assertTrue(conn.isReadOnly());
            try {
                stat.executeUpdate("create index test_id on test(id)");
                fail();
            } catch (SQLException e) {
                assertEquals(25006, e.getErrorCode());
            }

            try {
                stat.executeUpdate("insert into test(id, va)values(1, 'Hello')");
                fail();
            } catch (SQLException e) {
                assertEquals("25006", e.getSQLState());
            }

            try {
                stat.executeUpdate("update test set va = 'Hi' where id = 1");
                fail();
            } catch (SQLException e) {
                assertEquals(25006, e.getErrorCode());
            }

            try {
                stat.executeUpdate("delete from test where id = 1");
                fail();
            } catch (SQLException e) {
                assertEquals(25006, e.getErrorCode());
            }

            stat.execute("select * from test where id = 1");

            conn.setReadOnly(false);
            assertFalse(conn.isReadOnly());
            int n = stat.executeUpdate("insert into test(id, va)values(1, 'Hello')");
            assertEquals(1, n);
            n = stat.executeUpdate("update test set va = 'Hi' where id = 1");
            assertEquals(1, n);
            n = stat.executeUpdate("delete from test where id = 1");
            assertEquals(1, n);
        }
    }

    private void testConcurrentReadOnlyTransaction() throws SQLException {
        String dbName = "transaction";
        deleteDb(dbName);
        try (Connection conn = getConnection(dbName)) {
            Statement stat = conn.createStatement();
            conn.setAutoCommit(false);
            stat.execute("create table test(id int primary key, va varchar)");
            stat.executeUpdate("create index test_id on test(id)");
            stat.executeUpdate("insert into test(id, va)values(1, 'Hello')");
            stat.executeUpdate("insert into test(id, va)values(2, 'World')");
            conn.commit();

            int conc = 10;
            CountDownLatch startSignal = new CountDownLatch(conc);
            List<CompletableFuture<Void>> fs = new ArrayList<>();
            for (int i = 0; i < conc; i++) {
                fs.add(Utils.concRunAsync(() -> {
                    try (Connection c = getConnection(dbName)) {
                        c.setAutoCommit(false);
                        c.setReadOnly(true);

                        startSignal.await();
                        Statement s = c.createStatement();
                        ResultSet rs = s.executeQuery("select va from test where id = 1");
                        assertTrue(rs.next());
                        assertEquals("Hello", rs.getString(1));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
                startSignal.countDown();
            }

            for (CompletableFuture<Void> f: fs) {
                f.join();
            }
        }
    }

    private void testConcurrentReadWriteTransaction() throws SQLException {
        String dbName = "transaction";
        deleteDb(dbName);
        int oldTimeout = config.lockTimeout;
        config.lockTimeout = 1250;
        try (Connection conn = getConnection(dbName)) {
            Statement stat = conn.createStatement();
            conn.setAutoCommit(false);
            stat.execute("create table test(id int primary key, va varchar)");
            stat.executeUpdate("create index test_id on test(id)");
            stat.executeUpdate("insert into test(id, va)values(1, 'Hello')");
            stat.executeUpdate("insert into test(id, va)values(2, 'World')");
            conn.commit();

            int conc = 10;
            CountDownLatch startSignal = new CountDownLatch(conc);
            List<CompletableFuture<Void>> fs = new ArrayList<>();
            for (int i = 0; i < conc; i++) {
                int j = i;
                fs.add(Utils.concRunAsync(() -> {
                    try (Connection c = getConnection(dbName)) {
                        boolean readOnly = j % 3 != 0;
                        c.setAutoCommit(false);
                        c.setReadOnly(readOnly);

                        startSignal.await();
                        Statement s = c.createStatement();
                        if (readOnly) {
                            ResultSet rs = s.executeQuery("select va from test where id = 1");
                            assertTrue(rs.next());
                            String va = rs.getString(1);
                            assertEquals("Hello", va);

                            rs = s.executeQuery("select va from test where id = 2");
                            assertTrue(rs.next());
                            va = rs.getString(1);
                            assertTrue("World".equals(va) || "world".equals(va));
                        } else {
                            ResultSet rs = s.executeQuery("select va from test where id = 2");
                            assertTrue(rs.next());
                            String va = rs.getString(1);
                            assertTrue("World".equals(va) || "world".equals(va));

                            int n = s.executeUpdate("update test set va = 'world' where id = 2");
                            assertEquals(1, n);

                            rs = s.executeQuery("select va from test where id = 2");
                            assertTrue(rs.next());
                            va = rs.getString(1);
                            assertEquals("world", va);
                            c.commit();
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
                startSignal.countDown();
            }

            for (CompletableFuture<Void> f: fs) {
                f.join();
            }
        } finally {
            config.lockTimeout = oldTimeout;
        }
    }

    private void testConstraintCreationRollback() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int unique, p int)");
            stat.execute("insert into test values(1, 2)");
            assertThrows(ErrorCode.REFERENTIAL_INTEGRITY_VIOLATED_PARENT_MISSING_1, stat).execute(
                    "alter table test add constraint fail foreign key(p) references test(id)");
            stat.execute("insert into test values(2, 3)");
            stat.execute("drop table test");
        }
    }

    private void testCommitOnAutoCommitChange() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int primary key)");

            try (Connection conn2 = getConnection("transaction")) {
                conn2.setReadOnly(true);
                Statement stat2 = conn2.createStatement();

                conn.setAutoCommit(false);
                stat.execute("insert into test values(1)");

                // should have no effect
                conn.setAutoCommit(false);

                ResultSet rs = stat2.executeQuery("select count(*) from test");
                rs.next();
                assertEquals(0, rs.getInt(1));

                // should commit
                conn.setAutoCommit(true);

                rs = stat2.executeQuery("select * from test");
                assertTrue(rs.next());

                stat.execute("drop table test");
            }
        }
    }

    private void testConcurrentSelectForUpdate() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            conn.setAutoCommit(false);
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int primary key, name varchar)");
            stat.execute("create table test2(id int primary key, name varchar)");
            stat.execute("insert into test values(1, 'Hello'), (2, 'World')");
            stat.execute("insert into test2 values(1, 'A'), (2, 'B')");
            conn.commit();
            testConcurrentSelectForUpdateImpl(conn, "*");
            testConcurrentSelectForUpdateImpl(conn, "*, count(*) over ()");
        }
    }

    private void testConcurrentSelectForUpdateImpl(Connection conn, String expressions) throws SQLException {
        Connection conn2;
        PreparedStatement prep;
        prep = conn.prepareStatement("select * from test for update");
        prep.execute();
        conn2 = getConnection("transaction");
        try {
            conn2.setAutoCommit(false);
            if (this.config.networked) {
                assertThrows(ErrorCode.LOCK_TIMEOUT_1, conn2.createStatement()).
                        execute("select " + expressions + " from test for update");
            } else {
                assertThrows(ErrorCode.DEADLOCK_1, conn2.createStatement()).
                        execute("select " + expressions + " from test for update");
            }
        } finally {
            conn2.close();
        }
        conn.commit();

        prep = conn.prepareStatement("select " + expressions
                + " from test join test2 on test.id = test2.id for update");
        prep.execute();
        conn2 = getConnection("transaction");
        try {
            conn2.setAutoCommit(false);
            if (this.config.networked) {
                assertThrows(ErrorCode.LOCK_TIMEOUT_1, conn2.createStatement()).
                        execute("select * from test for update");
                assertThrows(ErrorCode.LOCK_TIMEOUT_1, conn2.createStatement()).
                        execute("select * from test2 for update");
            } else {
                assertThrows(ErrorCode.DEADLOCK_1, conn2.createStatement()).
                        execute("select * from test for update");
                assertThrows(ErrorCode.DEADLOCK_1, conn2.createStatement()).
                        execute("select * from test2 for update");
            }
        } finally {
            conn2.close();
        }
        conn.commit();
    }

    private void testForUpdate() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            conn.setAutoCommit(false);
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int primary key, name varchar)");
            stat.execute("insert into test values(1, 'Hello'), (2, 'World')");
            conn.commit();
            PreparedStatement prep = conn.prepareStatement(
                    "select * from test where id = 1 for update");
            prep.execute();
            // releases the lock
            conn.commit();
            prep.execute();
            try (Connection conn2 = getConnection("transaction")) {
                conn2.setAutoCommit(false);
                Statement stat2 = conn2.createStatement();
                // One write, multiple read in LMDB.
                if (this.config.networked) {
                    assertThrows(ErrorCode.LOCK_TIMEOUT_1, stat2).
                            execute("update test set name = 'Welt' where id = 2");
                    assertThrows(ErrorCode.LOCK_TIMEOUT_1, stat2).
                            execute("update test set name = 'Hallo' where id = 1");
                } else {
                    assertThrows(ErrorCode.DEADLOCK_1, stat2).
                            execute("update test set name = 'Welt' where id = 2");
                    assertThrows(ErrorCode.DEADLOCK_1, stat2).
                            execute("update test set name = 'Hallo' where id = 1");
                }
            }
        }
    }

    private void testForUpdate2() throws Exception {
        // Exclude some configurations to avoid spending too much time in sleep()
        if (config.networked || config.cipher != null) {
            return;
        }

        deleteDb("transaction");
        try(Connection conn1 = getConnection("transaction");
            Connection conn2 = getConnection("transaction")) {
            Statement stat1 = conn1.createStatement();
            stat1.execute("CREATE TABLE TEST (ID INT PRIMARY KEY, V INT)");
            conn1.setAutoCommit(false);
            conn2.createStatement().execute("SET LOCK_TIMEOUT 1000");
            testForUpdate2(conn1, stat1, conn2, false);
            testForUpdate2(conn1, stat1, conn2, true);
        }
    }

    private void testForUpdate2(Connection conn1, Statement stat1, Connection conn2, boolean forUpdate)
            throws Exception {
        testForUpdate2(conn1, stat1, conn2, forUpdate, false);
        testForUpdate2(conn1, stat1, conn2, forUpdate, true);
    }

    private void testForUpdate2(Connection conn1, Statement stat1, Connection conn2, boolean forUpdate,
            boolean window) throws Exception {
        testForUpdate2(conn1, stat1, conn2, forUpdate, window, false, false);
        testForUpdate2(conn1, stat1, conn2, forUpdate, window, false, true);
        testForUpdate2(conn1, stat1, conn2, forUpdate, window, true, false);
    }

    private void testForUpdate2(Connection conn1, Statement stat1, final Connection conn2, boolean forUpdate,
            boolean window, boolean deleted, boolean excluded) throws Exception {
        stat1.execute("MERGE INTO TEST KEY(ID) VALUES (1, 1)");
        conn1.commit();
        stat1.execute(deleted ? "DELETE FROM TEST WHERE ID = 1" : "UPDATE TEST SET V = 2 WHERE ID = 1");
        final int[] res = new int[1];
        final Exception[] ex = new Exception[1];
        StringBuilder builder = new StringBuilder("SELECT V");
        if (window) {
            builder.append(", RANK() OVER (ORDER BY ID)");
        }
        builder.append(" FROM TEST WHERE ID = 1");
        if (excluded) {
            builder.append(" AND V = 1");
        }
        if (forUpdate) {
            builder.append(" FOR UPDATE");
            conn2.setReadOnly(false);
        } else {
            conn2.setReadOnly(true);
        }
        String query = builder.toString();
        Thread t = new Thread(() -> {
            try (final PreparedStatement prep2 = conn2.prepareStatement(query)) {
                ResultSet resultSet = prep2.executeQuery();
                res[0] = resultSet.next() ? resultSet.getInt(1) : -1;
                conn2.commit();
            } catch (SQLException e) {
                ex[0] = e;
            }
        });
        t.start();
        Thread.sleep(100);
        conn1.commit();
        t.join();
        if (ex[0] != null) {
            throw ex[0];
        }
        assertEquals(forUpdate ? (deleted || excluded) ? -1 : 2 : 1, res[0]);
    }

    private void testForUpdate3() throws Exception {
        // Exclude some configurations to avoid spending too much time in sleep()
        if (config.networked || config.cipher != null) {
            return;
        }
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction");
             Connection conn2 = getConnection("transaction")) {
            Statement stat1 = conn1.createStatement();
            stat1.execute("CREATE TABLE TEST (ID INT PRIMARY KEY, V INT UNIQUE)");
            conn1.setAutoCommit(false);
            conn2.createStatement().execute("SET LOCK_TIMEOUT 2000");
            stat1.execute("MERGE INTO TEST KEY(ID) VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            conn1.commit();

            stat1.execute("UPDATE TEST SET V = 10 - V");
            final Exception[] ex = new Exception[1];
            Thread t = new Thread(() -> {
                try {
                    String query = "SELECT V FROM TEST ORDER BY V FOR UPDATE";
                    final PreparedStatement prep2 = conn2.prepareStatement(query);
                    ResultSet resultSet = prep2.executeQuery();
                    int previous = -1;
                    while (resultSet.next()) {
                        int value = resultSet.getInt(1);
                        assertTrue(previous + ">=" + value, previous < value);
                        previous = value;
                    }
                    conn2.commit();
                } catch (SQLException e) {
                    ex[0] = e;
                }
            });
            t.start();
            Thread.sleep(500);
            conn1.commit();
            t.join();
            if (ex[0] != null) {
                throw ex[0];
            }
        }
    }

    private void testForUpdate4() throws Exception {
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction");
            Connection conn2 = getConnection("transaction")) {
            Statement stat1 = conn1.createStatement();
            Statement stat2 = conn2.createStatement();
            stat1.execute("CREATE TABLE TEST(ID BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, V INT)");
            stat1.execute("INSERT INTO TEST(V) VALUES 1, 2, 3");
            conn1.setAutoCommit(false);
            conn2.setAutoCommit(false);
            stat1.execute("SET LOCK_TIMEOUT 200");
            conn1.commit();

            long n1 = System.nanoTime();
            stat2.execute("SELECT * FROM TEST WHERE ID = 1 FOR UPDATE");
            // Note that row level lock not supported in LMDB.
            int errorCode = this.config.networked? ErrorCode.LOCK_TIMEOUT_1: ErrorCode.DEADLOCK_1;
            assertThrows(errorCode, stat1)
                    .executeQuery("SELECT * FROM TEST ORDER BY ID FOR UPDATE SKIP LOCKED");
            long n2 = System.nanoTime();
            if (n2 - n1 > 5_000_000_000L) {
                fail("FOR UPDATE SKIP LOCKED is too slow");
            }
            conn1.commit();

            n1 = System.nanoTime();
            assertThrows(errorCode, stat1)
                    .executeQuery("SELECT * FROM TEST FOR UPDATE NOWAIT");
            n2 = System.nanoTime();
            if (n2 - n1 > 5_000_000_000L) {
                fail("FOR UPDATE NOWAIT is too slow");
            }
            assertThrows(errorCode, stat1)
                    .executeQuery("SELECT * FROM TEST FOR UPDATE WAIT 0.001");
            n1 = System.nanoTime();
            if (n1 - n2 > 5_000_000_000L) {
                fail("FOR UPDATE WAIT 0.001 is too slow");
            }
        }
    }

    private void testUpdate() throws Exception {
        final int count = 50;
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction")) {
            conn1.setAutoCommit(false);
            try (Connection conn2 = getConnection("transaction")) {
                conn2.setAutoCommit(false);
                Statement stat1 = conn1.createStatement();
                Statement stat2 = conn2.createStatement();
                stat1.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, \"VALUE\" BOOLEAN) AS "
                        + "SELECT X, FALSE FROM GENERATE_SERIES(1, " + count + ')');
                conn1.commit();
                final int[] r = new int[1];
                Thread t = new Thread(() -> {
                    int sum = 0;
                    try {
                        stat1.executeQuery("SELECT * FROM TEST").close();
                        PreparedStatement prep = conn1.prepareStatement(
                                "UPDATE TEST SET \"VALUE\" = TRUE WHERE ID = ? AND NOT \"VALUE\"");
                        for (int i = 1; i <= count; i++) {
                            prep.setInt(1, i);
                            prep.addBatch();
                        }
                        int[] a = prep.executeBatch();
                        for (int i : a) {
                            sum += i;
                        }
                        conn1.commit();
                    } catch (SQLException e) {
                        // Ignore
                    }
                    r[0] = sum;
                });
                t.start();

                stat2.execute("set LOCK_TIMEOUT 200");
                stat2.executeQuery("SELECT * FROM TEST").close();
                int sum = 0;
                PreparedStatement prep = conn2.prepareStatement(
                        "UPDATE TEST SET \"VALUE\" = TRUE WHERE ID = ? AND NOT \"VALUE\"");
                for (int i = 1; i <= count; i++) {
                    prep.setInt(1, i);
                    prep.addBatch();
                }
                int[] a = prep.executeBatch();
                for (int i : a) {
                    sum += i;
                }
                conn2.commit();
                t.join();
                assertEquals(count, sum + r[0]);
            }
        }
    }

    private void testMergeUsing() throws Exception {
        final int count = 50;
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction")) {
            conn1.setAutoCommit(false);
            try (Connection conn2 = getConnection("transaction")) {
                conn2.setAutoCommit(false);
                Statement stat1 = conn1.createStatement();
                Statement stat2 = conn2.createStatement();
                stat1.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, \"VALUE\" BOOLEAN) AS "
                        + "SELECT X, FALSE FROM GENERATE_SERIES(1, " + count + ')');
                conn1.commit();
                final int[] r = new int[1];
                Thread t = new Thread(() -> {
                    int sum = 0;
                    try {
                        stat1.executeQuery("SELECT * FROM TEST").close();
                        PreparedStatement prep = conn1.prepareStatement(
                                "MERGE INTO TEST T USING (SELECT ?1::INT X) S ON T.ID = S.X AND NOT T.\"VALUE\""
                                        + " WHEN MATCHED THEN UPDATE SET T.\"VALUE\" = TRUE"
                                        + " WHEN NOT MATCHED THEN INSERT VALUES (10000 + ?1, FALSE)");
                        for (int i = 1; i <= count; i++) {
                            prep.setInt(1, i);
                            prep.addBatch();
                        }
                        int[] a = prep.executeBatch();
                        for (int i : a) {
                            sum += i;
                        }
                        conn1.commit();
                    } catch (SQLException e) {
                        // Ignore
                    }
                    r[0] = sum;
                });
                t.start();

                stat2.execute("set LOCK_TIMEOUT 200");
                stat2.executeQuery("SELECT * FROM TEST").close();
                int sum = 0;
                PreparedStatement prep = conn2.prepareStatement(
                        "MERGE INTO TEST T USING (SELECT ?1::INT X) S ON T.ID = S.X AND NOT T.\"VALUE\""
                                + " WHEN MATCHED THEN UPDATE SET T.\"VALUE\" = TRUE"
                                + " WHEN NOT MATCHED THEN INSERT VALUES (10000 + ?1, FALSE)");
                for (int i = 1; i <= count; i++) {
                    prep.setInt(1, i);
                    prep.addBatch();
                }
                int[] a = prep.executeBatch();
                for (int i : a) {
                    sum += i;
                }
                conn2.commit();
                t.join();
                assertEquals(count * 2, sum + r[0]);
            }
        }
    }

    private void testDelete() throws Exception {
        String sql1 = "DELETE FROM TEST WHERE ID = ? AND NOT \"VALUE\"";
        String sql2 = "UPDATE TEST SET \"VALUE\" = TRUE WHERE ID = ? AND NOT \"VALUE\"";
        testDeleteImpl(sql1, sql2);
        testDeleteImpl(sql2, sql1);
    }

    private void testDeleteImpl(final String sql1, String sql2) throws Exception {
        final int count = 50;
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction")) {
            conn1.setAutoCommit(false);
            try (Connection conn2 = getConnection("transaction")) {
                conn2.setAutoCommit(false);
                Statement stat1 = conn1.createStatement();
                Statement stat2 = conn2.createStatement();
                stat1.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, \"VALUE\" BOOLEAN) AS "
                        + "SELECT X, FALSE FROM GENERATE_SERIES(1, " + count + ')');
                conn1.commit();

                final int[] r = new int[1];
                Thread t = new Thread(() -> {
                    int sum = 0;
                    try {
                        stat1.executeQuery("SELECT * FROM TEST").close();
                        PreparedStatement prep = conn1.prepareStatement(sql1);
                        for (int i = 1; i <= count; i++) {
                            prep.setInt(1, i);
                            prep.addBatch();
                        }
                        int[] a = prep.executeBatch();
                        for (int i : a) {
                            sum += i;
                        }
                        conn1.commit();
                    } catch (SQLException e) {
                        // Ignore
                    }
                    r[0] = sum;
                });
                t.start();

                stat2.execute("set lock_timeout 250");
                stat2.executeQuery("SELECT * FROM TEST").close();
                int sum = 0;
                PreparedStatement prep = conn2.prepareStatement(sql2);
                for (int i = 1; i <= count; i++) {
                    prep.setInt(1, i);
                    prep.addBatch();
                }
                int[] a = prep.executeBatch();
                for (int i : a) {
                    sum += i;
                }
                conn2.commit();
                t.join();
                assertEquals(count, sum + r[0]);
            }
        }
    }

    private void testRollback() throws SQLException {
        deleteDb("transaction");
        Connection conn = getConnection("transaction");
        try {
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int)");
            stat.execute("create index idx_id on test(id)");
            stat.execute("insert into test values(1), (1), (1)");
            if (!config.memory) {
                conn.close();
                conn = getConnection("transaction");
                stat = conn.createStatement();
            }
            conn.setAutoCommit(false);
            stat.execute("delete from test");
            conn.rollback();
            ResultSet rs;
            rs = stat.executeQuery("select * from test");
            assertResultRowCount(3, rs);
            rs = stat.executeQuery("select * from test where id = 1");
            assertResultRowCount(3, rs);
            conn.close();

            conn = getConnection("transaction");
            stat = conn.createStatement();
            stat.execute("create table master(id int primary key) as select 1");
            stat.execute("create table child1(id int references master(id) " +
                    "on delete cascade)");
            stat.execute("insert into child1 values(1), (1), (1)");
            stat.execute("create table child2(id int references master(id)) as select 1");
            if (!config.memory) {
                conn.close();
                conn = getConnection("transaction");
            }
            stat = conn.createStatement();
            assertThrows(
                    ErrorCode.REFERENTIAL_INTEGRITY_VIOLATED_CHILD_EXISTS_1, stat).
                    execute("delete from master");
            conn.rollback();
            rs = stat.executeQuery("select * from master where id=1");
            assertResultRowCount(1, rs);
            rs = stat.executeQuery("select * from child1");
            assertResultRowCount(3, rs);
            rs = stat.executeQuery("select * from child1 where id=1");
            assertResultRowCount(3, rs);
        } finally {
            conn.close();
        }
    }

    private void testRollback2() throws SQLException {
        deleteDb("transaction");
        Connection conn = getConnection("transaction");
        try {
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int)");
            stat.execute("create index idx_id on test(id)");
            stat.execute("insert into test values(1), (1)");
            if (!config.memory) {
                conn.close();
                conn = getConnection("transaction");
                stat = conn.createStatement();
            }
            conn.setAutoCommit(false);
            stat.execute("delete from test");
            conn.rollback();
            ResultSet rs;
            rs = stat.executeQuery("select * from test where id = 1");
            assertResultRowCount(2, rs);
            conn.close();

            conn = getConnection("transaction");
            stat = conn.createStatement();
            stat.execute("create table master(id int primary key) as select 1");
            stat.execute("create table child1(id int references master(id) " +
                    "on delete cascade)");
            stat.execute("insert into child1 values(1), (1)");
            stat.execute("create table child2(id int references master(id)) as select 1");
            if (!config.memory) {
                conn.close();
                conn = getConnection("transaction");
            }
            stat = conn.createStatement();
            assertThrows(
                    ErrorCode.REFERENTIAL_INTEGRITY_VIOLATED_CHILD_EXISTS_1, stat).
                    execute("delete from master");
            rs = stat.executeQuery("select * from master where id=1");
            assertResultRowCount(1, rs);
            rs = stat.executeQuery("select * from child1 where id=1");
            assertResultRowCount(2, rs);
        } finally {
            conn.close();
        }
    }

    private void testSetTransaction() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            conn.setAutoCommit(false);
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int)");
            stat.execute("insert into test values(1)");
            stat.execute("set @x = 1");
            conn.commit();
            assertSingleValue(stat, "select id from test", 1);
            assertSingleValue(stat, "call @x", 1);

            stat.execute("update test set id=2");
            stat.execute("set @x = 2");
            conn.rollback();
            assertSingleValue(stat, "select id from test", 1);
            assertSingleValue(stat, "call @x", 2);
        }
    }

    private void testReferential() throws SQLException {
        deleteDb("transaction");
        try (Connection c1 = getConnection("transaction")) {
            c1.setAutoCommit(false);
            Statement s1 = c1.createStatement();
            s1.execute("drop table if exists a");
            s1.execute("drop table if exists b");
            s1.execute("create table a (id integer generated by default as identity, " +
                    "code varchar(10) not null, primary key(id))");
            s1.execute("create table b (name varchar(100) not null, a integer, " +
                    "primary key(name), foreign key(a) references a(id))");
            try (Connection c2 = getConnection("transaction")) {
                c2.setAutoCommit(false);
                s1.executeUpdate("insert into A(code) values('one')");
                c1.rollback();
                Statement s2 = c2.createStatement();
                assertThrows(
                        ErrorCode.REFERENTIAL_INTEGRITY_VIOLATED_PARENT_MISSING_1, s2).
                        executeUpdate("insert into B values('two', 1)");
                c2.rollback();
                c1.rollback();
            }
        }
    }

    private void testClosingConnectionWithLockedTable() throws SQLException {
        deleteDb("transaction");
        try (Connection c1 = getConnection("transaction");
            Connection c2 = getConnection("transaction")) {
            c1.setAutoCommit(false);
            c2.setAutoCommit(false);

            Statement s1 = c1.createStatement();
            s1.execute("create table a (id integer generated by default as identity, " +
                    "code varchar(10) not null, primary key(id))");
            s1.executeUpdate("insert into a(code) values('one')");
            c1.commit();
            s1.executeQuery("select * from a for update");
            c1.close();

            Statement s2 = c2.createStatement();
            s2.executeQuery("select * from a for update");
        }
    }

    private void testClosingConnectionWithSessionTempTable() throws SQLException {
        deleteDb("transaction");
        try (Connection c1 = getConnection("transaction");
            Connection c2 = getConnection("transaction")) {
            c1.setAutoCommit(false);
            c2.setAutoCommit(false);

            Statement s1 = c1.createStatement();
            s1.execute("create local temporary table a (id int, x BLOB)");
            c1.commit();
            c1.close();

            Statement s2 = c2.createStatement();
            s2.execute("create table c (id int)");
        }
    }

    private void testSavepoint() throws SQLException {
        deleteDb("transaction");
        try (Connection conn = getConnection("transaction")) {
            Statement stat = conn.createStatement();
            stat.execute("CREATE TABLE TEST0(ID IDENTITY, NAME VARCHAR)");
            stat.execute("CREATE TABLE TEST1(NAME VARCHAR, " +
                    "ID IDENTITY, X TIMESTAMP DEFAULT CURRENT_TIMESTAMP)");
            conn.setAutoCommit(false);
            int[] count = new int[2];
            int[] countCommitted = new int[2];
            int[] countSave = new int[2];
            int len = getSize(2000, 10000);
            Random random = new Random(10);
            Savepoint sp = null;
            for (int i = 0; i < len; i++) {
                int tableId = random.nextInt(2);
                String table = "TEST" + tableId;
                int op = random.nextInt(6);
                switch (op) {
                    case 0:
                        stat.execute("INSERT INTO " + table + "(NAME) VALUES('op" + i + "')");
                        count[tableId]++;
                        break;
                    case 1:
                        if (count[tableId] > 0) {
                            String countSql = "select count(*) from "+ table;
                            ResultSet rs = stat.executeQuery(countSql);
                            assertTrue(rs.next());
                            assertEquals(count[tableId], rs.getInt(1));
                            rs.close();

                            int updateCount = stat.executeUpdate(
                                    "DELETE FROM " + table +
                                            " WHERE ID=SELECT MIN(ID) FROM " + table);
                            rs = stat.executeQuery(countSql);
                            assertTrue(rs.next());
                            assertEquals(count[tableId] - 1, rs.getInt(1));
                            rs.close();

                            assertEquals(1, updateCount);
                            count[tableId]--;
                        }
                        break;
                    case 2:
                        sp = conn.setSavepoint();
                        countSave[0] = count[0];
                        countSave[1] = count[1];
                        break;
                    case 3:
                        if (sp != null) {
                            conn.rollback(sp);
                            sp = null;
                            count[0] = countSave[0];
                            count[1] = countSave[1];
                        }
                        break;
                    case 4:
                        conn.commit();
                        sp = null;
                        countCommitted[0] = count[0];
                        countCommitted[1] = count[1];
                        break;
                    case 5:
                        conn.rollback();
                        sp = null;
                        count[0] = countCommitted[0];
                        count[1] = countCommitted[1];
                        break;
                    default:
                }
                checkTableCount(stat, "TEST0", count[0]);
                checkTableCount(stat, "TEST1", count[1]);
            }
        }
    }

    private void checkTableCount(Statement stat, String tableName, int count)
            throws SQLException {
        try (ResultSet rs = stat.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            rs.next();
            assertEquals(count, rs.getInt(1));
        }
    }

    private void testIsolation() throws SQLException {
        try (Connection conn = getConnection("transaction")) {
            trace("default TransactionIsolation=" + conn.getTransactionIsolation());
            conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            assertEquals(Connection.TRANSACTION_READ_COMMITTED, conn.getTransactionIsolation());
            conn.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            assertEquals(Connection.TRANSACTION_SERIALIZABLE, conn.getTransactionIsolation());
            Statement stat = conn.createStatement();
            assertTrue(conn.getAutoCommit());
            conn.setAutoCommit(false);
            assertFalse(conn.getAutoCommit());
            conn.setAutoCommit(true);
            assertTrue(conn.getAutoCommit());
            test(stat, "CREATE TABLE TEST(ID INT PRIMARY KEY)");
            conn.commit();
            test(stat, "INSERT INTO TEST VALUES(0)");
            conn.rollback();
            testValue(stat, "SELECT COUNT(*) FROM TEST", "1");
            conn.setAutoCommit(false);
            test(stat, "DELETE FROM TEST");
            // testValue("SELECT COUNT(*) FROM TEST", "0");
            conn.rollback();
            testValue(stat, "SELECT COUNT(*) FROM TEST", "1");
            conn.commit();
            conn.setAutoCommit(true);
            testNestedResultSets(conn);
            conn.setAutoCommit(false);
            testNestedResultSets(conn);
        }
    }

    private void testIsolationLevels() throws SQLException {
        for (int isolationLevel : new int[] {
                Connection.TRANSACTION_REPEATABLE_READ,
                Constants.TRANSACTION_SNAPSHOT,
                Connection.TRANSACTION_SERIALIZABLE }) {
            deleteDb("transaction");
            try (Connection conn1 = getConnection("transaction");
                 Connection conn2 = getConnection("transaction")) {
                Statement stat1 = conn1.createStatement();
                Statement stat2 = conn2.createStatement();
                stat1.execute("CREATE TABLE TEST1(ID INT PRIMARY KEY) AS VALUES 1, 2");
                stat1.execute("CREATE TABLE TEST2(ID INT PRIMARY KEY, V INT) AS VALUES (1, 10), (2, 20)");

                conn2.setAutoCommit(false);
                // Read committed
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 2);
                conn2.rollback();
                stat1.execute("INSERT INTO TEST1 VALUES 3");
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 3);
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 2);
                conn2.rollback();
                stat1.execute("INSERT INTO TEST2 VALUES (3, 30)");
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 3);

                // Repeatable read or serializable
                conn2.setTransactionIsolation(isolationLevel);
                conn2.setReadOnly(true);
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 3);
                stat1.execute("INSERT INTO TEST1 VALUES 4");
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 3);
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 3);
                stat1.execute("INSERT INTO TEST2 VALUES (4, 40)");
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 3);
                conn2.commit();
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 4);
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 4);
                stat1.execute("ALTER TABLE TEST2 ADD CONSTRAINT FK FOREIGN KEY(ID) REFERENCES TEST1(ID)");
                conn2.commit();
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 4);
                stat1.execute("INSERT INTO TEST1 VALUES 5");
                stat1.execute("INSERT INTO TEST2 VALUES (5, 50)");
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 4);
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 4);
                conn2.commit();
                testIsolationLevelsCheckRowsAndCount(stat2, 1, 5);
                testIsolationLevelsCheckRowsAndCount(stat2, 2, 5);
                conn2.rollback();
                conn2.setReadOnly(false);
                stat2.execute("INSERT INTO TEST1 VALUES 6");
                stat2.execute("INSERT INTO TEST2 VALUES (6, 60)");
                stat2.execute("DELETE FROM TEST2 WHERE ID IN (1, 3)");
                stat2.execute("UPDATE TEST2 SET V = 45 WHERE ID = 4");
                stat2.execute("INSERT INTO TEST1 VALUES 8");
                stat2.execute("INSERT INTO TEST2 VALUES (8, 80)");
                stat2.execute("INSERT INTO TEST1 VALUES 9");
                stat2.execute("INSERT INTO TEST2 VALUES (9, 90)");
                stat2.execute("DELETE FROM TEST2 WHERE ID = 9");
                conn2.commit();
                conn2.setReadOnly(true);
                stat2.execute("select * from TEST1 where id = 1");
                stat1.execute("INSERT INTO TEST1 VALUES 7");
                stat1.execute("INSERT INTO TEST2 VALUES (7, 70)");
                testIsolationLevelsCheckRowsAndCount2(stat2, 1, 1, 2, 3, 4, 5, 6, 8, 9);

                // Read uncommitted not supported in LMDB
                //testIsolationLevelsCheckRowsAndCount2(stat3, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9);

                // Repeatable read or serializable
                try (ResultSet rs = stat2.executeQuery("SELECT COUNT(*) FROM TEST2")) {
                    rs.next();
                    assertEquals(5, rs.getLong(1));
                }
                try (ResultSet rs = stat2.executeQuery("SELECT ID, V FROM TEST2 ORDER BY ID")) {
                    assertTrue(rs.next());
                    assertEquals(2, rs.getInt(1));
                    assertEquals(20, rs.getInt(2));
                    assertTrue(rs.next());
                    assertEquals(4, rs.getInt(1));
                    assertEquals(45, rs.getInt(2));
                    assertTrue(rs.next());
                    assertEquals(5, rs.getInt(1));
                    assertEquals(50, rs.getInt(2));
                    assertTrue(rs.next());
                    assertEquals(6, rs.getInt(1));
                    assertEquals(60, rs.getInt(2));
                    assertTrue(rs.next());
                    assertEquals(8, rs.getInt(1));
                    assertEquals(80, rs.getInt(2));
                    assertFalse(rs.next());
                }
                conn2.rollback();
                stat1.execute("INSERT INTO TEST1 VALUES 11");
                stat1.execute("INSERT INTO TEST2 VALUES (11, 110)");
                conn2.commit();
                conn2.setReadOnly(false);
                testIsolationLevelsCheckRowsAndCount2(stat1, 2, 2, 4, 5, 6, 7, 8, 11);
                testIsolationLevelsCheckRowsAndCount2(stat2, 2, 2, 4, 5, 6, 7, 8, 11);
                stat2.execute("INSERT INTO TEST1 VALUES 10");
                stat2.execute("INSERT INTO TEST2 VALUES (9, 90), (10, 100)");
                stat2.execute("DELETE FROM TEST2 WHERE ID = 9");
                testIsolationLevelsCheckRowsAndCount2(stat2, 2, 2, 4, 5, 6, 7, 8, 10, 11);
                conn2.commit();
                stat1.execute("ALTER TABLE TEST2 DROP CONSTRAINT FK");
                try (ResultSet rs = stat2.executeQuery("SELECT COUNT(*) FROM TEST1")) {
                    rs.next();
                    assertEquals(11, rs.getLong(1));
                }
                conn2.rollback();
                stat1.execute("INSERT INTO TEST2 VALUES (20, 200)");
                try (ResultSet rs = stat2.executeQuery("SELECT COUNT(*) FROM TEST2")) {
                    rs.next();
                    assertEquals(9, rs.getLong(1));
                }
            }
        }
        deleteDb("transaction");
    }

    private void testIsolationLevelsCheckRowsAndCount(Statement stat, int table, int expected)
            throws SQLException {
        try (ResultSet rs = stat.executeQuery("SELECT COUNT(*) FROM TEST" + table)) {
            rs.next();
            assertEquals(expected, rs.getLong(1));
        }
        try (ResultSet rs = stat.executeQuery("SELECT ID FROM TEST" + table + " ORDER BY ID")) {
            for (int i = 0; ++i <= expected;) {
                assertTrue(rs.next());
                assertEquals(i, rs.getInt(1));
            }
            assertFalse(rs.next());
        }
    }

    private void testIsolationLevelsCheckRowsAndCount2(Statement stat, int table, int... values)
            throws SQLException {
        try (ResultSet rs = stat.executeQuery("SELECT COUNT(*) FROM TEST" + table)) {
            rs.next();
            assertEquals(values.length, rs.getLong(1));
        }
        try (ResultSet rs = stat.executeQuery("SELECT ID FROM TEST" + table + " ORDER BY ID")) {
            for (int expected : values) {
                assertTrue(rs.next());
                assertEquals(expected, rs.getInt(1));
            }
            assertFalse(rs.next());
        }
    }

    private void testNestedResultSets(Connection conn) throws SQLException {
        Statement stat = conn.createStatement();
        test(stat, "CREATE TABLE NEST1(ID INT PRIMARY KEY,\"VALUE\" VARCHAR(255))");
        test(stat, "CREATE TABLE NEST2(ID INT PRIMARY KEY,\"VALUE\" VARCHAR(255))");
        DatabaseMetaData meta = conn.getMetaData();
        ArrayList<String> result = new ArrayList<>();
        ResultSet rs1, rs2;
        rs1 = meta.getTables(null, null, "NEST%", null);
        while (rs1.next()) {
            String table = rs1.getString("TABLE_NAME");
            rs2 = meta.getColumns(null, null, table, null);
            while (rs2.next()) {
                String column = rs2.getString("COLUMN_NAME");
                trace("Table: " + table + " Column: " + column);
                result.add(table + "." + column);
            }
        }
        // should be NEST1.ID, NEST1.NAME, NEST2.ID, NEST2.NAME
        assertEquals(result.toString(), 4, result.size());
        result = new ArrayList<>();
        test(stat, "INSERT INTO NEST1 VALUES(1,'A')");
        test(stat, "INSERT INTO NEST1 VALUES(2,'B')");
        test(stat, "INSERT INTO NEST2 VALUES(1,'1')");
        test(stat, "INSERT INTO NEST2 VALUES(2,'2')");
        Statement s1 = conn.createStatement();
        Statement s2 = conn.createStatement();
        rs1 = s1.executeQuery("SELECT * FROM NEST1 ORDER BY ID");
        while (rs1.next()) {
            rs2 = s2.executeQuery("SELECT * FROM NEST2 ORDER BY ID");
            while (rs2.next()) {
                String v1 = rs1.getString("VALUE");
                String v2 = rs2.getString("VALUE");
                result.add(v1 + "/" + v2);
            }
        }
        // should be A/1, A/2, B/1, B/2
        assertEquals(result.toString(), 4, result.size());
        result = new ArrayList<>();
        rs1 = s1.executeQuery("SELECT * FROM NEST1 ORDER BY ID");
        rs2 = s1.executeQuery("SELECT * FROM NEST2 ORDER BY ID");
        assertThrows(ErrorCode.OBJECT_CLOSED, rs1).next();
        // this is already closed, so but closing again should no do any harm
        rs1.close();
        while (rs2.next()) {
            String v1 = rs2.getString("VALUE");
            result.add(v1);
        }
        // should be A, B
        assertEquals(result.toString(), 2, result.size());
        test(stat, "DROP TABLE NEST1");
        test(stat, "DROP TABLE NEST2");
    }

    private void testValue(Statement stat, String sql, String data)
            throws SQLException {
        ResultSet rs = stat.executeQuery(sql);
        rs.next();
        String s = rs.getString(1);
        assertEquals(data, s);
    }

    private void test(Statement stat, String sql) throws SQLException {
        trace(sql);
        stat.execute(sql);
    }

    private void testIsolationLevelsCountAggregate() throws SQLException {
        testIsolationLevelsCountAggregate(Connection.TRANSACTION_REPEATABLE_READ, 15);
        testIsolationLevelsCountAggregate(Connection.TRANSACTION_SERIALIZABLE, 15);
    }

    private void testIsolationLevelsCountAggregate(int isolationLevel, long committedOther)
            throws SQLException {
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction");
             Connection conn2 = getConnection("transaction")) {
            Statement stat1 = conn1.createStatement();
            stat1.execute("CREATE TABLE TEST(V BIGINT) AS VALUES 1, 2, 3, 4, 5, 18");
            conn1.setTransactionIsolation(isolationLevel);
            conn1.setAutoCommit(false);
            conn1.setReadOnly(true);
            PreparedStatement all = conn1.prepareStatement("SELECT COUNT(*) FROM TEST");
            PreparedStatement simple = conn1.prepareStatement("SELECT COUNT(V) FROM TEST");

            conn2.setAutoCommit(false);
            Statement stat2 = conn2.createStatement();

            testIsolationLevelsCountAggregate(all, simple, 6);
            stat2.executeUpdate("DELETE FROM TEST WHERE V IN(3, 4)");
            stat2.executeUpdate("INSERT INTO TEST SELECT * FROM SYSTEM_RANGE(10, 17)");
            conn2.commit();
            conn2.setReadOnly(true);

            conn1.rollback();
            conn1.setReadOnly(false);
            stat1.executeUpdate("DELETE FROM TEST WHERE V = 2");
            stat1.executeUpdate("INSERT INTO TEST SELECT * FROM SYSTEM_RANGE(6, 9)");
            testIsolationLevelsCountAggregate(all, simple, 15);
            conn1.commit();
            conn1.setReadOnly(true);
            testIsolationLevelsCountAggregate(all, simple, 15);

            conn2.setReadOnly(false);
            stat2.executeUpdate("DELETE FROM TEST WHERE V = 17");
            stat2.executeUpdate("INSERT INTO TEST VALUES 19, 20");
            conn2.commit();
            testIsolationLevelsCountAggregate(all, simple, committedOther);
        }
    }

    private void testIsolationLevelsCountAggregate(PreparedStatement all, PreparedStatement simple, long expected)
            throws SQLException {
        try (ResultSet rs = all.executeQuery()) {
            rs.next();
            assertEquals(expected, rs.getLong(1));
        }
        try (ResultSet rs = simple.executeQuery()) {
            rs.next();
            assertEquals(expected, rs.getLong(1));
        }
    }

    private void testIsolationLevelsMetadata() throws SQLException {
        deleteDb("transaction");
        try (Connection conn1 = getConnection("transaction");
             Connection conn2 = getConnection("transaction")) {
            PreparedStatement prep1 = conn1.prepareStatement(
                    "SELECT ISOLATION_LEVEL, SESSION_ID = SESSION_ID() FROM INFORMATION_SCHEMA.SESSIONS");
            PreparedStatement prep2 = conn2.prepareStatement(
                    "SELECT ISOLATION_LEVEL, SESSION_ID = SESSION_ID() FROM INFORMATION_SCHEMA.SESSIONS");
            for (int isolationLevel : new int[] { Connection.TRANSACTION_READ_UNCOMMITTED,
                    Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ,
                    Constants.TRANSACTION_SNAPSHOT, Connection.TRANSACTION_SERIALIZABLE }) {
                conn2.setTransactionIsolation(isolationLevel);
                String level;
                switch (isolationLevel) {
                case Connection.TRANSACTION_READ_UNCOMMITTED:
                    level = "READ UNCOMMITTED";
                    break;
                case Connection.TRANSACTION_READ_COMMITTED:
                    level = "READ COMMITTED";
                    break;
                case Connection.TRANSACTION_REPEATABLE_READ:
                    level = "REPEATABLE READ";
                    break;
                case Constants.TRANSACTION_SNAPSHOT:
                    level = "SNAPSHOT";
                    break;
                case Connection.TRANSACTION_SERIALIZABLE:
                    level = "SERIALIZABLE";
                    break;
                default:
                    throw new IllegalArgumentException();
                }
                ResultSet rs = prep1.executeQuery();
                while (rs.next()) {
                    if (rs.getBoolean(2)) {
                        assertEquals("READ COMMITTED", rs.getString(1));
                    } else {
                        assertEquals(level, rs.getString(1));
                    }
                }
                rs = prep2.executeQuery();
                while (rs.next()) {
                    if (rs.getBoolean(2)) {
                        assertEquals(level, rs.getString(1));
                    } else {
                        assertEquals("READ COMMITTED", rs.getString(1));
                    }
                }
            }
        }
        deleteDb("transaction");
    }

}
