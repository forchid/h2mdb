/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.mdbstore.db;

import org.h2.command.ddl.CreateTableData;
import org.h2.engine.Constants;
import org.h2.engine.Database;
import org.h2.engine.IsolationLevel;
import org.h2.engine.SessionLocal;
import org.h2.mdbstore.MDBStore;
import org.h2.mvstore.db.MVTable;
import org.h2.mvstore.db.ValueDataType;
import org.h2.mvstore.type.MetaType;
import org.h2.storage.RollbackListener;
import org.h2.storage.StorageEngine;
import org.h2.storage.Tx;
import org.h2.store.InDoubtTransaction;
import org.h2.store.fs.FileUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.zip.ZipOutputStream;

public class MDBEngine implements StorageEngine {

    private final String fileName;

    /**
     * The store.
     */
    private final MDBStore mdbStore;

    public MDBEngine(Database db) {
        String dbPath = db.getDatabasePath();
        MDBStore.Builder builder = new MDBStore.Builder();
        if (dbPath != null) {
            String fileName = dbPath + Constants.SUFFIX_MDB_FILE;
            this.fileName = fileName;
            builder.fileName(fileName);
            if (db.isReadOnly()) {
                builder.readOnly();
            } else if (!FileUtils.exists(fileName)) {
                // possibly create the directory
                String dir = FileUtils.getParent(fileName);
                if (FileUtils.canWrite(dir)) {
                    FileUtils.createDirectories(dir);
                }
            }
        } else {
            this.fileName = null;
        }
        this.mdbStore = builder.metaDataType(new MetaType<>(db, null))
                .dataType(new ValueDataType(db, null))
                .lockTimeout(db.getLockTimeout())
                .open();
    }

    @Override
    public void init(RollbackListener listener) {
        // noop in LMDB
    }

    @Override
    public MDBStore getTransactionStore() {
        return this.mdbStore;
    }

    @Override
    public MVTable createTable(CreateTableData data) {
        return null;
    }

    @Override
    public void removeTable(MVTable table) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean isReadOnly() {
        return this.mdbStore.isReadOnly();
    }

    @Override
    public boolean isClosed() {
        return this.mdbStore.isClosed();
    }

    @Override
    public void close(int allowedCompactionTime) {
        this.mdbStore.close(allowedCompactionTime);
    }

    @Override
    public void closeImmediately() {
        this.mdbStore.closeImmediately();
    }

    @Override
    public Tx begin(RollbackListener listener, int timeoutMillis, int ownerId,
                    IsolationLevel isolationLevel) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void endLeftoverTransactions() {
        throw new UnsupportedOperationException();
    }

    @Override
    public ArrayList<InDoubtTransaction> getInDoubtTransactions() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void prepareCommit(SessionLocal session, String transactionName) {
        throw new UnsupportedOperationException();
    }

    @Override
    public MVTable getTable(String tableName) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void removeTemporaryMaps(BitSet objectIds) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void flush() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void sync() {
        this.mdbStore.sync();
    }

    @Override
    public void backup(ZipOutputStream out) throws IOException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void statisticsStart() {
        throw new UnsupportedOperationException();
    }

    @Override
    public Map<String, Integer> statisticsEnd() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void populateInfo(BiConsumer<String, String> consumer) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Throwable getPanicException() {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getFileReadCount() {
        return 0;
    }

    @Override
    public long getFileWriteCount() {
        return 0;
    }

    @Override
    public long getFileSize() {
        return 0;
    }

    @Override
    public int getCacheSize() {
        return 0;
    }

    @Override
    public int getCacheSizeUsed() {
        return 0;
    }

    @Override
    public int getAutoCommitDelay() {
        return 0;
    }

    @Override
    public void setAutoCommitDelay(int millis) {

    }

    @Override
    public int getRetentionTime() {
        return 0;
    }

    @Override
    public void setRetentionTime(int ms) {

    }

    @Override
    public void setCacheSize(int kb) {

    }

}
