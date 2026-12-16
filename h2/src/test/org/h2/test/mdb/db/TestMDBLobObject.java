/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.db;

import java.io.Serializable;

/**
 * A utility class for TestLob.
 */
class TestMDBLobObject implements Serializable {

    private static final long serialVersionUID = 1L;
    String data;

    TestMDBLobObject(String data) {
        this.data = data;
    }

    @Override
    public String toString() {
        return "TestMDBLobObject: " + data;
    }

}
