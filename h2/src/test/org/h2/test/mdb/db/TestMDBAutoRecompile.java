/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.db;

import org.h2.api.ErrorCode;
import org.h2.test.TestBase;
import org.h2.test.mdb.TestMDBDb;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Tests if prepared statements are re-compiled when required.
 */
public class TestMDBAutoRecompile extends TestMDBDb {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase test = TestBase.createCaller().init();
        test.config.networked = false;
        test.config.memory = true;
        test.testFromMain();
    }

    @Override
    public void test() throws SQLException {
        deleteDb("autoRecompile");
        try (Connection conn = getConnection("autoRecompile")) {
            Statement stat = conn.createStatement();
            stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY)");
            PreparedStatement prep = conn.prepareStatement("SELECT * FROM TEST");
            assertEquals(1, prep.executeQuery().getMetaData().getColumnCount());
            stat.execute("ALTER TABLE TEST ADD COLUMN NAME VARCHAR(255)");
            assertEquals(2, prep.executeQuery().getMetaData().getColumnCount());
            stat.execute("DROP TABLE TEST");
            stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, X INT, Y INT)");
            assertEquals(3, prep.executeQuery().getMetaData().getColumnCount());
            // TODO test auto-recompile with insert..select, views and so on

            prep = conn.prepareStatement("INSERT INTO TEST VALUES(1, 2, 3)");
            stat.execute("ALTER TABLE TEST ADD COLUMN Z INT");
            assertThrows(ErrorCode.COLUMN_COUNT_DOES_NOT_MATCH, prep).execute();
            assertThrows(ErrorCode.COLUMN_COUNT_DOES_NOT_MATCH, prep).execute();
        }
        deleteDb("autoRecompile");
    }

}
