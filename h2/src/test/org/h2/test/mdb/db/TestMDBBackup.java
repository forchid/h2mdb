/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.db;

import org.h2.api.DatabaseEventListener;
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;
import org.h2.test.mdb.TestMDBDb;
import org.h2.tools.Backup;
import org.h2.tools.Restore;
import org.h2.util.Task;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test for the BACKUP SQL statement.
 */
public class TestMDBBackup extends TestMDBDb {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase test = TestBase.createCaller().init();
        test.config.big = true;
        test.config.lazy = true;
        test.config.networked = false;
        test.testFromMain();
    }

    @Override
    public boolean isEnabled() {
        if (config.memory) {
            return false;
        }
        return true;
    }

    @Override
    public void test() throws SQLException {
        testConcurrentBackup();
        testBackupRestoreLobStatement();
        testBackupRestoreLob();
        testBackup();
        deleteDb("backup");
        FileUtils.delete(getBaseDir() + "/backup.zip");
    }

    private void testConcurrentBackup() throws SQLException {
        if (config.networked || !config.big) {
            return;
        }
        deleteDb("backup");
        String url = getURL("backup", true);
        try (Connection conn = getConnection(url)) {
            final Statement stat = conn.createStatement();
            stat.execute("create table test(id int primary key, name varchar)");
            stat.execute("insert into test select x, 'Hello' from system_range(1, 2)");
            conn.setAutoCommit(false);
            try (Connection conn1 = getConnection(url)) {
                final AtomicLong updateEnd = new AtomicLong();
                final Statement stat1 = conn.createStatement();
                Task task = new Task() {
                    @Override
                    public void call() throws Exception {
                        while (!stop) {
                            if (System.nanoTime() < updateEnd.get()) {
                                stat.execute("update test set name = 'Hallo'");
                                stat1.execute("checkpoint");
                                stat.execute("update test set name = 'Hello'");
                                stat.execute("commit");
                                stat.execute("checkpoint");
                            } else {
                                Thread.sleep(10);
                            }
                        }
                    }
                };
                try (Connection conn2 = getConnection(url + ";database_event_listener='" +
                        BackupListener.class.getName() + "'")) {
                    Statement stat2 = conn2.createStatement();
                    task.execute();
                    for (int i = 0; i < 10; i++) {
                        updateEnd.set(System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
                        stat2.execute("backup to '" + getBaseDir() + "/backup.zip'");
                        stat2.execute("checkpoint");
                        Restore.execute(getBaseDir() + "/backup.zip", getBaseDir() + "/t" + i, "backup");
                        Connection conn3 = getConnection("t" + i + "/backup");
                        Statement stat3 = conn3.createStatement();
                        stat3.execute("script");
                        ResultSet rs = stat3.executeQuery(
                                "select * from test where name='Hallo'");
                        while (rs.next()) {
                            fail();
                        }
                        conn3.close();
                    }
                    task.get();
                }
            }
        }
    }

    /**
     * A backup listener to test concurrent backup.
     */
    public static class BackupListener implements DatabaseEventListener {

        @Override
        public void setProgress(int state, String name, long x, long max) {
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                // ignore
            }
            if (x % 400 == 0) {
                // System.out.println("state: " + state +
                //    " name: " + name + " x:" + x + "/" + max);
            }
        }

    }

    private void testBackupRestoreLob() throws SQLException {
        deleteDb("backup");
        try (Connection conn = getConnection("backup")) {
            conn.createStatement().execute(
                    "create table test(x clob) as select space(10000)");
            conn.close();
            Backup.execute(getBaseDir() + "/backup.zip",
                    getBaseDir(), "backup", true);
            deleteDb("backup");
            Restore.execute(getBaseDir() + "/backup.zip",
                    getBaseDir(), "backup");
        }
    }

    private void testBackupRestoreLobStatement() throws SQLException {
        deleteDb("backup");
        try (Connection conn = getConnection("backup")) {
            conn.createStatement().execute(
                    "create table test(x clob) as select space(10000)");
            conn.createStatement().execute("backup to '" +
                    getBaseDir() + "/backup.zip" + "'");
            conn.close();
            deleteDb("backup");
            Restore.execute(getBaseDir() + "/backup.zip",
                    getBaseDir(), "backup");
        }
    }

    private void testBackup() throws SQLException {
        deleteDb("backup");
        deleteDb("restored");
        String baseDir = getBaseDir();
        try (Connection conn1 = getConnection("backup")) {
            Statement stat1;
            stat1 = conn1.createStatement();
            stat1.execute("create table test" +
                    "(id int primary key, name varchar(255))");
            stat1.execute("insert into test values" +
                    "(1, 'first'), (2, 'second')");
            stat1.execute("create table testlob" +
                    "(id int primary key, b blob, c clob)");
            stat1.execute("insert into testlob values" +
                    "(1, repeat(char(0), 10000), space(10000))");
            try (Connection conn2 = getConnection("backup")) {
                Statement stat2 = conn2.createStatement();
                stat2.execute("insert into test values(3, 'third')");
                conn2.setAutoCommit(false);
                stat2.execute("insert into test values(4, 'fourth (uncommitted)')");
                stat2.execute("insert into testlob values(2, ' ', '00')");

                stat1.execute("backup to '" + baseDir + "/backup.zip'");
                conn2.rollback();
                checkTestBackupData(stat2);
                conn2.setAutoCommit(true);
                assertEqualDatabases(stat1, stat2);

                Restore.execute(baseDir + "/backup.zip", baseDir, "restored");
                try (Connection conn3 = getConnection("restored")) {
                    Statement stat3 = conn3.createStatement();
                    checkTestBackupData(stat3);
                    assertEqualDatabases(stat1, stat3);
                }
            }
        }
        deleteDb("restored");
    }

    private void checkTestBackupData(Statement stat) throws SQLException {
        try (ResultSet rs = stat.executeQuery("select name from test where id in(1,2) order by id")) {
            assertTrue(rs.next());
            assertEquals("first", rs.getString(1));
            assertTrue(rs.next());
            assertEquals("second", rs.getString(1));
            assertFalse(rs.next());
        }
        try (ResultSet rs = stat.executeQuery("select name from test where id=3")) {
            assertTrue(rs.next());
            assertEquals("third", rs.getString(1));
            assertFalse(rs.next());
        }
        try (ResultSet rs = stat.executeQuery("select name from test where id=4")) {
            assertFalse(rs.next());
        }

        try (ResultSet rs = stat.executeQuery("select id from testlob order by id")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertFalse(rs.next());
        }
    }

}
