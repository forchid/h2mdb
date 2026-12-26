/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.api.ErrorCode;
import org.h2.command.ddl.CreateTableData;
import org.h2.engine.Constants;
import org.h2.engine.Database;
import org.h2.engine.IsolationLevel;
import org.h2.engine.SessionLocal;
import org.h2.expression.Expression;
import org.h2.mdbstore.MDBStore;
import org.h2.mdbstore.tx.MDBTx;
import org.h2.mdbstore.tx.MDBTxEngine;
import org.h2.message.DbException;
import org.h2.mvstore.db.ValueDataType;
import org.h2.mvstore.type.MetaType;
import org.h2.result.ResultExternal;
import org.h2.result.SortOrder;
import org.h2.storage.tx.RollbackListener;
import org.h2.storage.db.StoreEngine;
import org.h2.storage.tx.Tx;
import org.h2.storage.db.StoreTable;
import org.h2.store.InDoubtTransaction;
import org.h2.store.fs.FileUtils;
import org.h2.util.StringUtils;
import org.lmdbjava.Dbi;
import org.lmdbjava.Env;
import org.lmdbjava.LmdbException;

import static org.lmdbjava.LmdbNativeException.PageCorruptedException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.BiConsumer;
import java.util.zip.ZipOutputStream;

public class MDBStoreEngine implements StoreEngine {

    private static final AtomicIntegerFieldUpdater<MDBStoreEngine> temporaryMapIdUpdater
            = AtomicIntegerFieldUpdater.newUpdater(MDBStoreEngine.class, "temporaryMapId");

    private final String fileName;

    /**
     * The store.
     */
    //private
    final MDBStore mdbStore;
    private final MDBTxEngine txEngine;

    private volatile int temporaryMapId;

    /**
     * The map of open tables.
     * Key: the map name, value: the table.
     */
    private final ConcurrentMap<String, MDBTable> tableMap = new ConcurrentHashMap<>();

    public MDBStoreEngine(Database db) {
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

        int lockTimeout = db.getLockTimeout();
        boolean failed = true;
        try {
            if (db.getSettings().mdbNoSync) {
                builder.noSync();
            }
            this.mdbStore = builder.lockTimeout(lockTimeout).open();
            this.txEngine = new MDBTxEngine(db, this,
                    new MetaType<>(db, null),
                    new ValueDataType(db, null), lockTimeout);
            failed = false;
        } catch (LmdbException e) {
            throw convertLmdbException(e);
        } finally {
            if (failed) closeImmediately();
        }
    }

    public MDBStore getMdbStore() {
        return this.mdbStore;
    }

    @Override
    public void init(RollbackListener listener) {
        // noop in LMDB
    }

    @Override
    public MDBTxEngine getTransactionStore() {
        return this.txEngine;
    }

    @Override
    public MDBTable createTable(CreateTableData data) {
        try {
            MDBTable table = new MDBTable(data, this);
            this.tableMap.put(table.getMapName(), table);
            return table;
        } catch (LmdbException e) {
            throw convertLmdbException(e);
        }
    }

    @Override
    public void removeTable(StoreTable table) {
        MDBTable t = (MDBTable)table;
        this.tableMap.remove(t.getMapName());
    }

    @Override
    public boolean isReadOnly() {
        return this.mdbStore.isReadOnly();
    }

    @Override
    public boolean isSingleWriter() {
        return true;
    }

    @Override
    public boolean isClosed() {
        return this.mdbStore.isClosed();
    }

    @Override
    public void close(int allowedCompactionTime) {
        try {
            this.txEngine.close();
            this.mdbStore.close(allowedCompactionTime);
        } catch (LmdbException e) {
            this.mdbStore.closeImmediately();
            throw DbException.get(ErrorCode.IO_EXCEPTION_1, e, "Closing");
        }
    }

    @Override
    public void closeImmediately() {
        try {
            if (this.txEngine != null) {
                this.txEngine.closeImmediately();
            }
        } finally {
            if (this.mdbStore != null) {
                this.mdbStore.closeImmediately();
            }
        }
    }

    @Override
    public Tx begin(RollbackListener listener, int timeoutMillis, int ownerId,
                    IsolationLevel isolationLevel, boolean readOnly) {
        return this.txEngine.begin(listener, timeoutMillis, ownerId, isolationLevel, readOnly);
    }

    @Override
    public void endLeftoverTransactions() {
        // ok in LMDB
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
    public MDBTable getTable(String tableName) {
        return this.tableMap.get(tableName);
    }

    @Override
    public void removeTemporaryMaps(SessionLocal session, BitSet objectIds) {
        MDBTx tx = (MDBTx) session.getTransaction();
        for (String name : tx.getMapNames()) {
            if (name.startsWith("temp.")) {
                tx.removeMap(name);
            } else if (name.startsWith("table.") || name.startsWith("index.")) {
                int start = name.indexOf('.') + 1;
                int id = StringUtils.parseUInt31(name, start, name.length());
                if (!objectIds.get(id)) {
                    tx.removeMap(name);
                }
            }
        }
    }

    @Override
    public void flush() {
        MDBStore store = this.mdbStore;
        if (store.isPersistent() && !store.isReadOnly()) {
            sync();
        }
    }

    @Override
    public void sync() {
        this.mdbStore.sync();
    }

    @Override
    public void backup(ZipOutputStream out) throws IOException {
        this.mdbStore.backup(out);
    }

    @Override
    public void statisticsStart() {
        // noop
    }

    @Override
    public Map<String, Integer> statisticsEnd() {
        return Collections.emptyMap();
    }

    @Override
    public void populateInfo(BiConsumer<String, String> consumer) {
        // NOOP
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

    @Override
    public ResultExternal createResultExternal(Database db, Expression[] expressions, boolean distinct,
                                               int[] distinctIndexes, int visibleColumnCount, int resultColumnCount,
                                               SortOrder sort) {
        return MDBTempResult.of(db, expressions, distinct, distinctIndexes, visibleColumnCount,
                resultColumnCount, sort);
    }

    /**
     * Get the name of the next available temporary map.
     *
     * @return the map name
     */
    public String nextTemporaryMapName() {
        return "temp." + temporaryMapIdUpdater.getAndIncrement(this);
    }

    /**
     * Convert a LmdbException to the similar exception used
     * for the table/sql layers.
     *
     * @param e the illegal state exception
     * @return the database exception
     */
    public DbException convertLmdbException(LmdbException e) {
        if (e instanceof MDBStore.LockTimeoutException) {
            throw DbException.get(ErrorCode.LOCK_TIMEOUT_1, e, e.getMessage());
        } else if (e instanceof Dbi.BadValueSizeException) {
            throw DbException.get(ErrorCode.PROGRAM_LIMIT_EXCEEDED, e, e.getMessage());
        } else if (e instanceof MDBStore.FileLockedException) {
            throw DbException.get(ErrorCode.DATABASE_ALREADY_OPEN_1, e, fileName);
        } if (e instanceof MDBStore.NotOpenException || e instanceof Env.AlreadyClosedException) {
            throw DbException.get(ErrorCode.DATABASE_IS_CLOSED, e, this.fileName);
        } else if (e instanceof Dbi.BadDbiException || e instanceof Dbi.IncompatibleException) {
            throw DbException.get(ErrorCode.IO_EXCEPTION_1, e, fileName);
        } else if (e instanceof Env.VersionMismatchException) {
            throw DbException.get(ErrorCode.FILE_VERSION_ERROR_1, e, this.fileName);
        } else if (e instanceof Env.FileInvalidException || e instanceof PageCorruptedException) {
            throw DbException.get(ErrorCode.FILE_CORRUPTED_1, e, this.fileName);
        } else {
            throw DbException.get(ErrorCode.GENERAL_ERROR_1, e, e.getMessage());
        }
    }

}
