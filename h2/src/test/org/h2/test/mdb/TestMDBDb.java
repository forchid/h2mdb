/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb;

import org.h2.test.TestDb;

import java.sql.Connection;
import java.sql.SQLException;

public abstract class TestMDBDb extends TestDb {

    static {
        System.setProperty("h2.mdbNosync", "true");
    }

    @Override
    protected String getURL(String name, boolean admin) {
        name = addOption(name, "MDB_STORE", "true");
        return super.getURL(name, admin);
    }

    protected Connection getConnection(String name, boolean mvcc) throws SQLException {
        if (mvcc) {
            return getConnectionInternal(
                    super.getURL(name, true),
                    getUser(), getPassword());
        } else {
            return getConnection(name);
        }
    }

}
