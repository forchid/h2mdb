/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.db;

import org.h2.test.TestBase;
import org.h2.test.mdb.TestMDBDb;

import java.sql.*;

/**
 * Test database info such as `STORE_ENGINE()`.
 */
public class TestMDBDatabaseInfo extends TestMDBDb {

    private Connection conn;
    private Statement stat;

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase test = TestBase.createCaller().init();
        test.config.networked = false;
        test.config.lazy = true;
        test.testFromMain();
    }

    @Override
    public void test() throws Exception {
        deleteDb(getTestName());

        testTryChangeMVCCToMDB();
        testTryChangeMDBToMVCC();

        deleteDb(getTestName());
    }

    private void testTryChangeMVCCToMDB() throws SQLException {
        if (this.config.memory) {
            return;
        }

        deleteDb(getTestName());
        try {
            String mvccStore = "MVCC_STORE";
            reconnect(true);
            stat.executeUpdate("create table mvcc(id int primary key, name varchar(50))");
            for (int i = 1; i < 1000; i++) {
                stat.executeUpdate("insert into mvcc values ("+ i +", 'MVCC')");
            }

            ResultSet rs = stat.executeQuery("call STORE_ENGINE()");
            rs.next();
            assertEquals(mvccStore, rs.getString(1));
            assertFalse(rs.next());

            rs = stat.executeQuery("select STORE_ENGINE()");
            rs.next();
            assertEquals(mvccStore, rs.getString(1));
            assertFalse(rs.next());

            reconnect(true);
            rs = stat.executeQuery("select id, name from mvcc where id = 1");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("MVCC", rs.getString(2));
            assertFalse(rs.next());

            // Changing the connection parameter `MDB_STORE` ignored when the db existing
            reconnect();
            rs = stat.executeQuery("select id, name from mvcc where id = 1");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("MVCC", rs.getString(2));
            assertFalse(rs.next());

            rs = stat.executeQuery("call STORE_ENGINE()");
            rs.next();
            assertEquals(mvccStore, rs.getString(1));
            assertFalse(rs.next());
        } finally {
            disconnect();
        }
    }

    private void testTryChangeMDBToMVCC() throws SQLException {
        if (this.config.memory) {
            return;
        }

        deleteDb(getTestName());
        try {
            String mdbStore= "MDB_STORE";
            reconnect();
            stat.executeUpdate("create table mdb(id int primary key, name varchar(50))");
            for (int i = 1; i < 1000; i++) {
                stat.executeUpdate("insert into mdb values ("+ i +", 'MDB')");
            }

            ResultSet rs = stat.executeQuery("call STORE_ENGINE()");
            rs.next();
            assertEquals(mdbStore, rs.getString(1));
            assertFalse(rs.next());

            rs = stat.executeQuery("select STORE_ENGINE()");
            rs.next();
            assertEquals(mdbStore, rs.getString(1));
            assertFalse(rs.next());

            reconnect();
            rs = stat.executeQuery("select id, name from mdb where id = 1");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("MDB", rs.getString(2));
            assertFalse(rs.next());

            // Changing the connection parameter `MVCC_STORE` ignored when the db existing
            reconnect(true);
            rs = stat.executeQuery("select id, name from mdb where id = 1");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals("MDB", rs.getString(2));
            assertFalse(rs.next());

            rs = stat.executeQuery("call STORE_ENGINE()");
            rs.next();
            assertEquals(mdbStore, rs.getString(1));
            assertFalse(rs.next());
        } finally {
            disconnect();
        }
    }

    private void reconnect() throws SQLException {
        reconnect(false);
    }

    private void reconnect(boolean mvcc) throws SQLException {
        if (conn != null) {
            disconnect();
        }
        conn = getConnection(getTestName(), mvcc);
        stat = conn.createStatement();
    }

    private void disconnect() throws SQLException {
        if (conn != null) {
            if (stat != null) {
                stat.close();
                stat = null;
            }
            conn.close();
            conn = null;
        }
    }

}
