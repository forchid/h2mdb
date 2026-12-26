/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb;

import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;

import java.io.File;

/**
 * The MDBStore base test.
 */
public abstract class TestMDBBase extends TestBase {

    static {
        System.setProperty("h2.mdbNosync", "true");
        System.setProperty("h2.mdbStore", "true");
    }

    protected String prepareFile() {
        return prepareFile(null);
    }

    protected String prepareFile(String sub) {
        String testDir = getTestDir(File.separator + "mdb");
        FileUtils.createDirectories(testDir);

        String testName = getTestName() + (sub == null? "": "-"+sub);
        String baseDir = getBaseDir();
        String filePath = baseDir + File.separator + testName;
        FileUtils.createDirectories(baseDir);
        FileUtils.delete(filePath);

        return filePath;
    }

}
