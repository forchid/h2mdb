/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.db;

import org.h2.api.ErrorCode;
import org.h2.command.query.Select;
import org.h2.test.TestBase;
import org.h2.test.mdb.TestMDBDb;
import org.h2.tools.SimpleResultSet;
import org.h2.value.ValueInteger;

import java.sql.*;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Index tests for MDB storage engine.
 */
public class TestMDBIndex extends TestMDBDb {

    private static int testFunctionIndexCounter;

    private Connection conn;
    private Statement stat;
    private final Random random = new Random();

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase test = TestBase.createCaller().init();
        test.config.diskResult = true;
        test.config.traceTest = false;
        test.config.memory = false;
        test.config.networked = true;
        test.config.lazy = true;
        test.testFromMain();
    }

    @Override
    public void test() throws SQLException {
        deleteDb("index");
        testOrderIndex();
        testIndexTypes();
        testHashIndexOnMemoryTable();
        testErrorMessage();
        testDuplicateKeyException();
        testNullPrimaryKeyException();
        testNullUniqueKey();
        testNullMultiColumnUniqueKey();
        testNullIndex();
        int to = config.lockTimeout;
        config.lockTimeout = 50000;
        try {
            testConcurrentUpdate();
        } finally {
            config.lockTimeout = to;
        }
        testNonUniqueHashIndex();
        testRenamePrimaryKey();
        testRandomized();
        testDescIndex();
        testHashIndex();
        testCompoundIndex_4161();

        if (config.networked && config.big) {
            return;
        }

        random.setSeed(100);

        deleteDb("index");
        testWideIndex(147);
        testWideIndex(313);
        // max key size 511 in LMDB.
        testWideIndex(505);
        testWideIndex(506);
        if (config.big) {
            Random r = new Random();
            for (int j = 0; j < 10; j++) {
                int i = r.nextInt(3000);
                if ((i % 100) == 0) {
                    trace("width: %s", i);
                }
                testWideIndex(i);
            }
        }

        testLike();
        testConstraint();
        testLargeIndex();
        testMultiColumnIndex();

        testHashIndex(true, false);
        testHashIndex(false, false);
        testHashIndex(true, true);
        testHashIndex(false, true);

        testMultiColumnHashIndex();
        testFunctionIndex();
        deleteDb("index");

        // This test uses own connection
        testEnumIndex();
    }

    private void testOrderIndex() throws SQLException {
        try (Connection conn = getConnection("index")) {
            stat = conn.createStatement();
            stat.execute("create table test(id int, name varchar)");
            stat.execute("insert into test values (2, 'a'), (1, 'a')");
            stat.execute("create index on test(name)");
            ResultSet rs = stat.executeQuery(
                    "select id from test where name = 'a' order by id");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertTrue(rs.next());
            assertEquals(2, rs.getInt(1));
            assertFalse(rs.next());
        }
        deleteDb("index");
    }

    private void testIndexTypes() throws SQLException {
        try (Connection conn = getConnection("index")) {
            stat = conn.createStatement();
            for (String type : new String[]{"unique", "hash", "unique hash"}) {
                stat.execute("create table test(id int)");
                stat.execute("create " + type + " index idx_name on test(id)");
                stat.execute("insert into test select x from system_range(1, 1000)");
                ResultSet rs = stat.executeQuery("select * from test where id=100");
                assertTrue(rs.next());
                assertFalse(rs.next());
                stat.execute("delete from test where id=100");
                rs = stat.executeQuery("select * from test where id=100");
                assertFalse(rs.next());
                rs = stat.executeQuery("select min(id), max(id) from test");
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1));
                assertEquals(1000, rs.getInt(2));
                stat.execute("drop table test");
            }
        }
        deleteDb("index");
    }

    private void testErrorMessage() throws SQLException {
        reconnect();
        try {
            stat.execute("create table test(id int primary key, name varchar)");
            testErrorMessage("PRIMARY", "KEY", " ON PUBLIC.TEST(ID)");
            stat.execute("create table test(id int, name varchar primary key)");
            testErrorMessage("PRIMARY_KEY_2 ON PUBLIC.TEST(NAME)");
            stat.execute("create table test(id int, name varchar, primary key(id, name))");
            testErrorMessage("PRIMARY_KEY_2 ON PUBLIC.TEST(ID, NAME)");
            stat.execute("create table test(id int, name varchar, primary key(name, id))");
            testErrorMessage("PRIMARY_KEY_2 ON PUBLIC.TEST(NAME, ID)");
            stat.execute("create table test(id int, name int primary key)");
            testErrorMessage("PRIMARY", "KEY", " ON PUBLIC.TEST(NAME)");
            stat.execute("create table test(id int, name int, unique(name))");
            testErrorMessage("CONSTRAINT_2 INDEX PUBLIC.CONSTRAINT_INDEX_2 ON PUBLIC.TEST(NAME NULLS FIRST)");
            stat.execute("create table test(id int, name int, " +
                    "constraint abc unique(name, id))");
            testErrorMessage("ABC INDEX PUBLIC.ABC_INDEX_2 ON PUBLIC.TEST(NAME NULLS FIRST, ID NULLS FIRST)");
        } finally {
            disconnect();
        }
    }

    private void testErrorMessage(String... expected) throws SQLException {
        try {
            stat.execute("INSERT INTO TEST VALUES(1, 1)");
            stat.execute("INSERT INTO TEST VALUES(1, 1)");
            fail();
        } catch (SQLException e) {
            String m = e.getMessage();
            int start = m.indexOf('"'), end = m.lastIndexOf('"');
            String s = m.substring(start + 1, end);
            for (String t : expected) {
                assertContains(s, t);
            }
        }
        stat.execute("drop table test");
    }

    private void testDuplicateKeyException() throws SQLException {
        reconnect();
        try {
            stat.execute("create table test(id int primary key, name varchar(255))");
            stat.execute("create unique index idx_test_name on test(name)");
            stat.execute("insert into TEST values(1, 'Hello')");
            try {
                stat.execute("insert into TEST values(2, 'Hello')");
                fail();
            } catch (SQLException ex) {
                assertEquals(ErrorCode.DUPLICATE_KEY_1, ex.getErrorCode());
                String m = ex.getMessage();
                // The format of the VALUES clause varies a little depending on the
                // type of the index, so just test that we're getting useful info
                // back.
                assertContains(m, "IDX_TEST_NAME ON PUBLIC.TEST(NAME NULLS FIRST)");
                assertContains(m, "'Hello'");
            }

            // Test the atomicity for a single `INSERT` statement.
            try (ResultSet rs = stat.executeQuery("select id, name from test")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt("id"));
                assertEquals("Hello", rs.getString("name"));
                assertFalse(rs.next());
            }

            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testNullPrimaryKeyException() throws SQLException {
        reconnect();
        try {
            stat.execute("create table test(id int primary key, name varchar(255))");
            stat.execute("insert into TEST values(1, 'Hello')");
            try {
                stat.execute("insert into TEST values(NULL, 'World')");
                fail();
            } catch (SQLException ex) {
                assertEquals(ErrorCode.NULL_NOT_ALLOWED, ex.getErrorCode());
            }

            try (ResultSet rs = stat.executeQuery("select id, name from test")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt("id"));
                assertEquals("Hello", rs.getString("name"));
                assertFalse(rs.next());
            }

            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testNullUniqueKey() throws SQLException {
        reconnect();
        try {
            stat.execute("create table test(id int primary key, name varchar(255))");
            stat.execute("create unique index u_idx_test_name on test(name)");
            stat.execute("insert into TEST values(1, 'Hello')");
            stat.execute("insert into TEST values(2, NULL)");
            stat.execute("insert into TEST values(3, NULL)");

            try (ResultSet rs = stat.executeQuery("select id, name from test order by id")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt("id"));
                assertEquals("Hello", rs.getString("name"));
                assertTrue(rs.next());
                assertEquals(2, rs.getInt("id"));
                assertNull(rs.getString("name"));
                assertTrue(rs.next());
                assertEquals(3, rs.getInt("id"));
                assertNull(rs.getString("name"));
                assertFalse(rs.next());
            }

            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testNullMultiColumnUniqueKey() throws SQLException {
        reconnect();
        try {
            stat.execute("create table test(id int primary key, first_name varchar(50), last_name varchar(50))");
            stat.execute("create unique index u_idx_test_name on test(first_name, last_name)");
            stat.execute("insert into TEST values(1, 'Hello', 'World')");
            stat.execute("insert into TEST values(2, NULL, 'B')");
            stat.execute("insert into TEST values(3, 'A', NULL)");
            stat.execute("insert into TEST values(4, NULL, NULL)");
            stat.execute("insert into TEST values(5, NULL, NULL)");

            try (ResultSet rs = stat.executeQuery("select count(*) from test")) {
                assertTrue(rs.next());
                assertEquals(5, rs.getInt(1));
            }

            try (ResultSet rs = stat.executeQuery("select id, last_name from test where first_name='A'")) {
                assertTrue(rs.next());
                assertEquals(3, rs.getInt(1));
                assertNull(rs.getString(2));
                assertFalse(rs.next());
            }

            try (ResultSet rs = stat.executeQuery("select id, last_name from test " +
                    "where first_name='A' and last_name is null")) {
                assertTrue(rs.next());
                assertEquals(3, rs.getInt(1));
                assertNull(rs.getString(2));
                assertFalse(rs.next());
            }

            try (ResultSet rs = stat.executeQuery("select id, first_name from test where last_name = 'B'")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1));
                assertNull(rs.getString(2));
                assertFalse(rs.next());
            }

            try (ResultSet rs = stat.executeQuery("select id, first_name from " +
                    "test where first_name is null and last_name = 'B'")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1));
                assertNull(rs.getString(2));
                assertFalse(rs.next());
            }

            try (ResultSet rs = stat.executeQuery("select id, first_name, last_name from " +
                    "test where first_name is null and last_name is null order by id")) {
                assertTrue(rs.next());
                assertEquals(4, rs.getInt(1));
                assertNull(rs.getString(2));
                assertNull(rs.getString(3));

                assertTrue(rs.next());
                assertEquals(5, rs.getInt(1));
                assertNull(rs.getString(2));
                assertNull(rs.getString(3));

                assertFalse(rs.next());
            }

            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testNullIndex() throws SQLException {
        reconnect();
        try {
            stat.execute("create table test(id int primary key, name varchar(255))");
            stat.execute("create index idx_test_name on test(name)");
            stat.execute("insert into TEST values(1, 'Hello')");
            stat.execute("insert into TEST values(2, NULL)");
            stat.execute("insert into TEST values(3, NULL)");

            try (ResultSet rs = stat.executeQuery("select id, name from test order by id")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt("id"));
                assertEquals("Hello", rs.getString("name"));
                assertTrue(rs.next());
                assertEquals(2, rs.getInt("id"));
                assertNull(rs.getString("name"));
                assertTrue(rs.next());
                assertEquals(3, rs.getInt("id"));
                assertNull(rs.getString("name"));
                assertFalse(rs.next());
            }

            try (ResultSet rs = stat.executeQuery("select id, name from test where name is null order by id")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt("id"));
                assertNull(rs.getString("name"));
                assertTrue(rs.next());
                assertEquals(3, rs.getInt("id"));
                assertNull(rs.getString("name"));
                assertFalse(rs.next());
            }

            try (ResultSet rs = stat.executeQuery("select id, name from test where name=null order by id")) {
                assertFalse(rs.next());
            }
            try (ResultSet rs = stat.executeQuery("select id, name from test where name is not null order by id")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt("id"));
                assertEquals("Hello", rs.getString("name"));
                assertFalse(rs.next());
            }

            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private static class ConcurrentUpdateThread extends Thread {
        private final AtomicInteger concurrentUpdateId, concurrentUpdateValue;

        private final PreparedStatement psInsert, psDelete;

        boolean haveDuplicateKeyException;

        ConcurrentUpdateThread(Connection c, AtomicInteger concurrentUpdateId,
                AtomicInteger concurrentUpdateValue) throws SQLException {
            this.concurrentUpdateId = concurrentUpdateId;
            this.concurrentUpdateValue = concurrentUpdateValue;
            psInsert = c.prepareStatement("insert into test(id, v) values (?, ?)");
            psDelete = c.prepareStatement("delete from test where v = ?");
        }

        @Override
        public void run() {
            for (int i = 0; i < 10000; i++) {
                try {
                    if (Math.random() > 0.05) {
                        psInsert.setInt(1, concurrentUpdateId.incrementAndGet());
                        psInsert.setInt(2, concurrentUpdateValue.get());
                        psInsert.executeUpdate();
                    } else {
                        psDelete.setInt(1, concurrentUpdateValue.get());
                        psDelete.executeUpdate();
                    }
                } catch (SQLException ex) {
                    switch (ex.getErrorCode()) {
                    case 23505:
                        haveDuplicateKeyException = true;
                        break;
                    case 90131:
                        // Unlikely but possible
                        break;
                    default:
                        ex.printStackTrace();
                    }
                }
                if (Math.random() > 0.95)
                    concurrentUpdateValue.incrementAndGet();
            }
        }
    }

    private void testConcurrentUpdate() throws SQLException {
        try (Connection c = getConnection("index")) {
            Statement stat = c.createStatement();
            stat.execute("create table test(id int primary key, v int)");
            stat.execute("create unique index idx_value_name on test(v)");
            PreparedStatement check = c.prepareStatement("select v from test");
            ConcurrentUpdateThread[] threads = new ConcurrentUpdateThread[4];
            AtomicInteger concurrentUpdateId = new AtomicInteger(),
                            concurrentUpdateValue = new AtomicInteger();

            // The same connection
            for (int i = 0; i < threads.length; i++) {
                threads[i] = new ConcurrentUpdateThread(c, concurrentUpdateId, concurrentUpdateValue);
            }
            testConcurrentUpdateRun(threads, check);
            // Different connections
            Connection[] connections = new Connection[threads.length];
            try {
                for (int i = 0; i < threads.length; i++) {
                    Connection c2 = getConnection("index");
                    connections[i] = c2;
                    threads[i] = new ConcurrentUpdateThread(c2, concurrentUpdateId, concurrentUpdateValue);
                }
                testConcurrentUpdateRun(threads, check);
            } finally {
                for (Connection c2 : connections) {
                    if (c2 != null) c2.close();
                }
            }
            stat.execute("drop table test");
        }
    }

    private void testConcurrentUpdateRun(ConcurrentUpdateThread[] threads, PreparedStatement check)
            throws SQLException {
        for (ConcurrentUpdateThread t : threads) {
            t.start();
        }
        boolean haveDuplicateKeyException = false;
        for (ConcurrentUpdateThread t : threads) {
            try {
                t.join();
                haveDuplicateKeyException |= t.haveDuplicateKeyException;
            } catch (InterruptedException e) {
            }
        }
        assertTrue("haveDuplicateKeys", haveDuplicateKeyException);
        HashSet<Integer> set = new HashSet<>();
        try (ResultSet rs = check.executeQuery()) {
            while (rs.next()) {
                if (!set.add(rs.getInt(1))) {
                    fail("unique index violation");
                }
            }
        }
    }

    private void testNonUniqueHashIndex() throws SQLException {
        reconnect();
        try {
            stat.execute("create memory table test(id bigint, data bigint)");
            stat.execute("create hash index on test(id)");
            Random rand = new Random(1);
            PreparedStatement prepInsert = conn.prepareStatement(
                    "insert into test values(?, ?)");
            PreparedStatement prepDelete = conn.prepareStatement(
                    "delete from test where id=?");
            PreparedStatement prepSelect = conn.prepareStatement(
                    "select count(*) from test where id=?");
            HashMap<Long, Integer> map = new HashMap<>();
            for (int i = 0; i < 1000; i++) {
                long key = rand.nextInt(10) * 1000000000L;
                Integer r = map.get(key);
                int result = r == null ? 0 : (int) r;
                if (rand.nextBoolean()) {
                    prepSelect.setLong(1, key);
                    ResultSet rs = prepSelect.executeQuery();
                    rs.next();
                    assertEquals(result, rs.getInt(1));
                } else {
                    if (rand.nextBoolean()) {
                        prepInsert.setLong(1, key);
                        prepInsert.setInt(2, rand.nextInt());
                        prepInsert.execute();
                        map.put(key, result + 1);
                    } else {
                        prepDelete.setLong(1, key);
                        prepDelete.execute();
                        map.put(key, 0);
                    }
                }
            }
            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testRenamePrimaryKey() throws SQLException {
        if (config.memory) {
            return;
        }
        reconnect();
        try {
            stat.execute("create table test(id int not null)");
            stat.execute("alter table test add constraint x primary key(id)");
            ResultSet rs;
            rs = conn.getMetaData().getIndexInfo(null, null, "TEST", true, false);
            rs.next();
            String old = rs.getString("INDEX_NAME");
            stat.execute("alter index " + old + " rename to y");
            rs = conn.getMetaData().getIndexInfo(null, null, "TEST", true, false);
            rs.next();
            assertEquals("Y", rs.getString("INDEX_NAME"));
            reconnect();
            rs = conn.getMetaData().getIndexInfo(null, null, "TEST", true, false);
            rs.next();
            assertEquals("Y", rs.getString("INDEX_NAME"));
            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testRandomized() throws SQLException {
        boolean reopen = !config.memory;
        Random rand = new Random(1);
        reconnect();
        try {
            stat.execute("drop all objects");
            stat.execute("CREATE TABLE TEST(ID identity default on null)");
            int len = getSize(100, 1000);
            for (int i = 0; i < len; i++) {
                switch (rand.nextInt(4)) {
                    case 0:
                        if (rand.nextInt(10) == 0) {
                            if (reopen) {
                                trace("reconnect");
                                reconnect();
                            }
                        }
                        break;
                    case 1:
                        trace("insert");
                        stat.execute("insert into test(id) values(null)");
                        break;
                    case 2:
                        trace("delete");
                        stat.execute("delete from test");
                        break;
                    case 3:
                        trace("insert 1-100");
                        stat.execute("insert into test select null from system_range(1, 100)");
                        break;
                }
            }
            stat.execute("drop table test");
        } finally {
            disconnect();
        }
    }

    private void testHashIndex() throws SQLException {
        reconnect();
        try {
            stat.execute("create table testA(id int primary key, name varchar)");
            stat.execute("create table testB(id int primary key hash, name varchar)");
            int len = getSize(300, 3000);
            stat.execute("insert into testA select x, 'Hello' from " +
                    "system_range(1, " + len + ")");
            stat.execute("insert into testB select x, 'Hello' from " +
                    "system_range(1, " + len + ")");
            Random rand = new Random(1);
            for (int i = 0; i < len; i++) {
                int x = rand.nextInt(len);
                String sql = "";
                switch (rand.nextInt(3)) {
                    case 0:
                        sql = "delete from testA where id = " + x;
                        break;
                    case 1:
                        sql = "update testA set name = " + rand.nextInt(100) + " where id = " + x;
                        break;
                    case 2:
                        sql = "select name from testA where id = " + x;
                        break;
                    default:
                }
                boolean result = stat.execute(sql);
                if (result) {
                    ResultSet rs = stat.getResultSet();
                    String s1 = rs.next() ? rs.getString(1) : null;
                    rs = stat.executeQuery(sql.replace('A', 'B'));
                    String s2 = rs.next() ? rs.getString(1) : null;
                    assertEquals(s1, s2);
                } else {
                    int count1 = stat.getUpdateCount();
                    int count2 = stat.executeUpdate(sql.replace('A', 'B'));
                    assertEquals(count1, count2);
                }
            }
            stat.execute("drop table testA, testB");
        } finally {
            disconnect();
        }
    }

    private void reconnect() throws SQLException {
        disconnect();
        conn = getConnection("index");
        stat = conn.createStatement();
    }

    private void disconnect() throws SQLException {
        if (conn != null) {
            try {
                if (stat != null) stat.close();
            } finally {
                conn.close();
                conn = null;
            }
        }
    }

    private void testDescIndex() throws SQLException {
        if (config.memory) {
            return;
        }
        ResultSet rs;
        reconnect();
        try {
            stat.execute("CREATE TABLE TEST(ID INT)");
            stat.execute("CREATE INDEX IDX_ND ON TEST(ID DESC)");
            rs = conn.getMetaData().getIndexInfo(null, null, "TEST", false, false);
            rs.next();
            assertEquals("D", rs.getString("ASC_OR_DESC"));
            stat.execute("INSERT INTO TEST SELECT X FROM SYSTEM_RANGE(1, 30)");
            rs = stat.executeQuery(
                    "SELECT COUNT(*) FROM TEST WHERE ID BETWEEN 10 AND 20");
            rs.next();
            assertEquals(11, rs.getInt(1));
            reconnect();
            rs = conn.getMetaData().getIndexInfo(null, null, "TEST", false, false);
            rs.next();
            assertEquals("D", rs.getString("ASC_OR_DESC"));
            rs = stat.executeQuery(
                    "SELECT COUNT(*) FROM TEST WHERE ID BETWEEN 10 AND 20");
            rs.next();
            assertEquals(11, rs.getInt(1));
            stat.execute("DROP TABLE TEST");

            stat.execute("create table test(x int, y int)");
            stat.execute("insert into test values(1, 1), (1, 2)");
            stat.execute("create index test_x_y on test (x desc, y desc)");
            rs = stat.executeQuery("select * from test where x=1 and y<2");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals(1, rs.getInt(2));
            assertFalse(rs.next());
        } finally {
            disconnect();
        }
    }

    private String getRandomString(int len) {
        StringBuilder buff = new StringBuilder();
        for (int i = 0; i < len; i++) {
            buff.append((char) ('a' + random.nextInt(26)));
        }
        return buff.toString();
    }

    private void testWideIndex(int length) throws SQLException {
        reconnect();
        try {
            stat.execute("drop all objects");
            stat.execute("CREATE TABLE TEST(ID INT, NAME VARCHAR)");
            stat.execute("CREATE INDEX IDXNAME ON TEST(NAME)");
            try {
                for (int i = 0; i < 100; i++) {
                    stat.execute("INSERT INTO TEST VALUES(" + i +
                            ", SPACE(" + length + ") || " + i + " )");
                }
            } catch (SQLException e) {
                assertEquals(ErrorCode.PROGRAM_LIMIT_EXCEEDED, e.getErrorCode());
                assertTrue(length > 505);
                return;
            }

            ResultSet rs = stat.executeQuery("SELECT * FROM TEST ORDER BY NAME");
            while (rs.next()) {
                int id = rs.getInt("ID");
                String name = rs.getString("NAME");
                assertEquals("" + id, name.trim());
            }
            if (!config.memory) {
                reconnect();
                rs = stat.executeQuery("SELECT * FROM TEST ORDER BY NAME");
                while (rs.next()) {
                    int id = rs.getInt("ID");
                    String name = rs.getString("NAME");
                    assertEquals("" + id, name.trim());
                }
            }
            stat.execute("drop all objects");
        } finally {
            disconnect();
        }
    }

    private void testLike() throws SQLException {
        reconnect();
        try {
            stat.execute("CREATE TABLE ABC(ID INT, NAME VARCHAR)");
            stat.execute("INSERT INTO ABC VALUES(1, 'Hello')");
            stat.execute("INSERT INTO ABC VALUES(2, 'World')");
            PreparedStatement prep = conn.prepareStatement(
                    "SELECT * FROM ABC WHERE NAME LIKE CAST(? AS VARCHAR)");
            prep.setString(1, "Hi%");
            prep.execute();

            prep.setString(1, "H%");
            ResultSet rs = prep.executeQuery();
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("Hello", rs.getString(2));
            assertFalse(rs.next());
            rs.close();

            prep.setString(1, "%e%");
            rs = prep.executeQuery();
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("Hello", rs.getString(2));
            assertFalse(rs.next());
            rs.close();

            prep.setString(1, "%o");
            rs = prep.executeQuery();
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("Hello", rs.getString(2));
            assertFalse(rs.next());
            rs.close();

            prep.setString(1, "%o%");
            rs = prep.executeQuery();
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("Hello", rs.getString(2));
            assertTrue(rs.next());
            assertEquals(2, rs.getInt(1));
            assertEquals("World", rs.getString(2));
            assertFalse(rs.next());
            rs.close();

            stat.execute("DROP TABLE ABC");
        } finally {
            disconnect();
        }
    }

    private void testConstraint() throws SQLException {
        if (config.memory) {
            return;
        }
        reconnect();
        try {
            stat.execute("CREATE TABLE PARENT(ID INT PRIMARY KEY)");
            stat.execute("CREATE TABLE CHILD(ID INT PRIMARY KEY, " +
                    "PID INT, FOREIGN KEY(PID) REFERENCES PARENT(ID))");
            reconnect();
            stat.execute("DROP TABLE PARENT, CHILD");
        } finally {
            disconnect();
        }
    }

    private void testLargeIndex() throws SQLException {
        random.setSeed(10);
        reconnect();
        try {
            for (int i = 1; i < 100; i += getSize(1000, 7)) {
                stat.execute("DROP TABLE IF EXISTS TEST");
                stat.execute("CREATE TABLE TEST(NAME VARCHAR(" + i + "))");
                stat.execute("CREATE INDEX IDXNAME ON TEST(NAME)");
                PreparedStatement prep = conn.prepareStatement(
                        "INSERT INTO TEST VALUES(?)");
                for (int j = 0; j < getSize(2, 5); j++) {
                    prep.setString(1, getRandomString(i));
                    prep.execute();
                }
                if (!config.memory) {
                    conn.close();
                    conn = getConnection("index");
                    stat = conn.createStatement();
                }
                ResultSet rs = stat.executeQuery(
                        "SELECT COUNT(*) FROM TEST WHERE NAME > 'mdd'");
                rs.next();
                int count = rs.getInt(1);
                trace("%s count=%s", i, count);
            }

            stat.execute("DROP TABLE IF EXISTS TEST");
        } finally {
            disconnect();
        }
    }

    private void testHashIndex(boolean primaryKey, boolean hash)
            throws SQLException {
        if (config.memory) {
            return;
        }

        reconnect();
        try {
            stat.execute("DROP TABLE IF EXISTS TEST");
            if (primaryKey) {
                stat.execute("CREATE TABLE TEST(A INT PRIMARY KEY " +
                        (hash ? "HASH" : "") + ", B INT)");
            } else {
                stat.execute("CREATE TABLE TEST(A INT, B INT)");
                stat.execute("CREATE UNIQUE " + (hash ? "HASH" : "") + " INDEX ON TEST(A)");
            }
            PreparedStatement prep;
            prep = conn.prepareStatement("INSERT INTO TEST VALUES(?, ?)");
            int len = getSize(5, 1000);
            for (int a = 0; a < len; a++) {
                prep.setInt(1, a);
                prep.setInt(2, a);
                prep.execute();
                assertEquals(1,
                        getValue("SELECT COUNT(*) FROM TEST WHERE A=" + a));
                assertEquals(0,
                        getValue("SELECT COUNT(*) FROM TEST WHERE A=-1-" + a));
            }

            reconnect();

            prep = conn.prepareStatement("DELETE FROM TEST WHERE A=?");
            for (int a = 0; a < len; a++) {
                if (getValue("SELECT COUNT(*) FROM TEST WHERE A=" + a) != 1) {
                    assertEquals(1,
                            getValue("SELECT COUNT(*) FROM TEST WHERE A=" + a));
                }
                prep.setInt(1, a);
                assertEquals(1, prep.executeUpdate());
            }
            assertEquals(0, getValue("SELECT COUNT(*) FROM TEST"));
        } finally {
            disconnect();
        }
    }

    private void testMultiColumnIndex() throws SQLException {
        reconnect();
        try {
            // Prepare
            stat.execute("DROP TABLE IF EXISTS TEST");
            stat.execute("CREATE TABLE TEST(A INT, B INT)");
            PreparedStatement prep;
            prep = conn.prepareStatement("INSERT INTO TEST VALUES(?, ?)");
            int len = getSize(3, 260);
            for (int a = 0; a < len; a++) {
                prep.setInt(1, a);
                prep.setInt(2, a);
                prep.execute();
            }
            stat.execute("INSERT INTO TEST SELECT A, B FROM TEST");
            // Do test
            stat.execute("CREATE INDEX ON TEST(A, B)");
            prep = conn.prepareStatement("DELETE FROM TEST WHERE A=?");
            for (int a = 0; a < len; a++) {
                log("SELECT * FROM TEST");
                assertEquals(2,
                        getValue("SELECT COUNT(*) FROM TEST WHERE A=" + (len - a - 1)));
                assertEquals((len - a) * 2, getValue("SELECT COUNT(*) FROM TEST"));
                prep.setInt(1, len - a - 1);
                prep.execute();
            }
            assertEquals(0, getValue("SELECT COUNT(*) FROM TEST"));
        } finally {
            disconnect();
        }
    }

    private void testMultiColumnHashIndex() throws SQLException {
        if (config.memory) {
            return;
        }

        reconnect();
        try {
            stat.execute("DROP TABLE IF EXISTS TEST");
            stat.execute("CREATE TABLE TEST(A INT, B INT, DATA VARCHAR(255))");
            stat.execute("CREATE UNIQUE HASH INDEX IDX_AB ON TEST(A, B)");
            PreparedStatement prep;
            prep = conn.prepareStatement("INSERT INTO TEST VALUES(?, ?, ?)");
            // speed is quadratic (len*len)
            int len = getSize(2, 14);
            for (int a = 0; a < len; a++) {
                for (int b = 0; b < len; b += 2) {
                    prep.setInt(1, a);
                    prep.setInt(2, b);
                    prep.setString(3, "i(" + a + "," + b + ")");
                    prep.execute();
                }
            }

            reconnect();

            prep = conn.prepareStatement(
                    "UPDATE TEST SET DATA=DATA||? WHERE A=? AND B=?");
            for (int a = 0; a < len; a++) {
                for (int b = 0; b < len; b += 2) {
                    prep.setString(1, "u(" + a + "," + b + ")");
                    prep.setInt(2, a);
                    prep.setInt(3, b);
                    prep.execute();
                }
            }

            reconnect();

            ResultSet rs = stat.executeQuery(
                    "SELECT * FROM TEST WHERE DATA <> 'i('||a||','||b||')u('||a||','||b||')'");
            assertFalse(rs.next());
            assertEquals(len * (len / 2), getValue("SELECT COUNT(*) FROM TEST"));
            stat.execute("DROP TABLE TEST");
        } finally {
            disconnect();
        }
    }

    private void testHashIndexOnMemoryTable() throws SQLException {
        reconnect();
        try {
            stat.execute("drop table if exists hash_index_test");
            stat.execute("create memory table hash_index_test as " +
                    "select x as id, x % 10 as data from (select *  from system_range(1, 100))");
            stat.execute("create hash index idx2 on hash_index_test(data)");
            assertEquals(100,
                    getValue("select count(*) from hash_index_test"));
            assertEquals(1,
                    getValue("select data from hash_index_test where id = 1"));
            assertEquals(10,
                    getValue("select count(*) from hash_index_test where data = 1"));

            stat.execute("drop index idx2");
            stat.execute("create unique hash index idx2 on hash_index_test(id)");
            assertEquals(1,
                    getValue("select count(*) from hash_index_test where id = 1"));
        } finally {
            disconnect();
        }
    }

    private int getValue(String sql) throws SQLException {
        ResultSet rs = stat.executeQuery(sql);
        rs.next();
        return rs.getInt(1);
    }

    private void log(String sql) throws SQLException {
        trace(sql);
        ResultSet rs = stat.executeQuery(sql);
        int cols = rs.getMetaData().getColumnCount();
        while (rs.next()) {
            StringBuilder buff = new StringBuilder();
            for (int i = 0; i < cols; i++) {
                if (i > 0) {
                    buff.append(", ");
                }
                buff.append("[" + i + "]=" + rs.getString(i + 1));
            }
            trace(buff.toString());
        }
        trace("---done---");
    }

    /**
     * This method is called from the database.
     *
     * @return the result set
     */
    public static ResultSet testFunctionIndexFunction() {
        // There are additional callers like JdbcConnection.prepareCommand() and
        // CommandContainer.recompileIfRequired()
        for (StackTraceElement element : Thread.currentThread().getStackTrace()) {
            if (element.getClassName().startsWith(Select.class.getName())) {
                testFunctionIndexCounter++;
                break;
            }
        }
        SimpleResultSet rs = new SimpleResultSet();
        rs.addColumn("ID", Types.INTEGER, ValueInteger.PRECISION, 0);
        rs.addColumn("VALUE", Types.INTEGER, ValueInteger.PRECISION, 0);
        rs.addRow(1, 10);
        rs.addRow(2, 20);
        rs.addRow(3, 30);
        return rs;
    }

    private void testFunctionIndex() throws SQLException {
        testFunctionIndexCounter = 0;
        reconnect();
        try {
            stat.execute("CREATE ALIAS TEST_INDEX FOR '" + TestMDBIndex.class.getName() + ".testFunctionIndexFunction'");
            try (ResultSet rs = stat.executeQuery("SELECT * FROM TEST_INDEX() WHERE ID = 1 OR ID = 3")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1));
                assertEquals(10, rs.getInt(2));
                assertTrue(rs.next());
                assertEquals(3, rs.getInt(1));
                assertEquals(30, rs.getInt(2));
                assertFalse(rs.next());
            } finally {
                stat.execute("DROP ALIAS TEST_INDEX");
            }
            assertEquals(1, testFunctionIndexCounter);
        } finally {
            disconnect();
        }
    }

    private void testEnumIndex() throws SQLException {
        if (config.memory || config.networked) {
            return;
        }
        deleteDb("index");
        String url = "jdbc:h2:" + getBaseDir() + "/index;DB_CLOSE_DELAY=0";
        Connection conn = DriverManager.getConnection(url);
        try {
            Statement stat = conn.createStatement();

            stat.execute("CREATE TABLE TEST(ID INT, V ENUM('A', 'B'), CONSTRAINT PK PRIMARY KEY(ID, V))");
            stat.execute("INSERT INTO TEST VALUES (1, 'A'), (2, 'B')");

            conn.close();
            conn = DriverManager.getConnection(url);
            stat = conn.createStatement();

            stat.execute("DELETE FROM TEST WHERE V = 'A'");
            stat.execute("DROP TABLE TEST");
        } finally {
            conn.close();
        }
        deleteDb("index");
    }

    // Pick the better index when there are two competing indexes that both cover the required columns
    //
    // https://github.com/h2database/h2database/issues/4161
    private void testCompoundIndex_4161() throws SQLException {
        try (Connection conn = getConnection("index")) {
            stat = conn.createStatement();
            stat.execute("CREATE TABLE tbl ( c1 INTEGER, c2 INTEGER, c3 INTEGER, c4 INTEGER, c5 INTEGER, c6 INTEGER,"
                    + " c7 INTEGER );");
            stat.execute("insert into tbl select x, 0, 0, 0, 0, 0, 0 from system_range(1, 1000)");

            stat.execute("CREATE INDEX idx1 ON tbl ( c1, c2, c3, c4, c5 )");
            ResultSet rs = stat.executeQuery(
                    "EXPLAIN ANALYZE UPDATE tbl SET c6=6 WHERE c1=1 AND c2=2 AND c3=3 AND c4=4 AND c5=5");
            assertTrue(rs.next());
            assertContains(rs.getString(1), "PUBLIC.IDX1: C1 = 1");

            stat.execute("CREATE INDEX idx2 ON tbl ( c1, c7 )");
            rs = stat.executeQuery(
                    "EXPLAIN ANALYZE UPDATE tbl SET c6=6 WHERE c1=1 AND c2=2 AND c3=3 AND c4=4 AND c5=5");
            assertTrue(rs.next());
            assertContains(rs.getString(1), "PUBLIC.IDX1: C1 = 1");
        }
        deleteDb("index");
    }

}
