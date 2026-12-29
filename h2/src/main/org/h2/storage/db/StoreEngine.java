/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.storage.db;

import org.h2.command.ddl.CreateTableData;
import org.h2.engine.Database;
import org.h2.engine.IsolationLevel;
import org.h2.engine.SessionLocal;
import org.h2.expression.Expression;
import org.h2.result.ResultExternal;
import org.h2.result.SortOrder;
import org.h2.storage.tx.RollbackListener;
import org.h2.storage.tx.Tx;
import org.h2.storage.tx.TxEngine;
import org.h2.store.InDoubtTransaction;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.zip.ZipOutputStream;

/**
 * A storage engine with open tables for database, represents the
 * underlying store components such as MVStore or MDBStore db store.
 */
public interface StoreEngine {

    String getName();

    /**
     * Initialize the store. This is needed before a transaction can be opened.
     * If the transaction store is corrupt, this method can throw an exception,
     * in which case the store can only be used for reading.
     *
     * @param listener to notify about transaction rollback
     */
    void init(RollbackListener listener);

    TxEngine getTransactionStore();

    /**
     * Create a table.
     *
     * @param data CreateTableData
     * @return table created
     */
    StoreTable createTable(CreateTableData data);

    /**
     * Remove a table.
     *
     * @param table the table
     */
    void removeTable(StoreTable table);

    boolean isReadOnly();

    /**
     * Determine that store is open, or wait for it to be closed (by other thread)
     * @return true if store is open, false otherwise
     */
    boolean isClosed();

    /**
     * Close the store. Pending changes are persisted.
     *
     * @param allowedCompactionTime time (in milliseconds) allotted for store
     *                              housekeeping activity, 0 means none,
     *                              -1 means unlimited time (i.e.full compaction)
     */
    void close(int allowedCompactionTime);

    /**
     * Close the store, without persisting changes.
     */
    void closeImmediately();

    /**
     * Begin a new transaction.
     * @param listener to be notified in case of a rollback
     * @param timeoutMillis to wait for a blocking transaction
     * @param ownerId of the owner (Session?) to be reported by getBlockerId
     * @param isolationLevel of new transaction
     * @param readOnly of new transaction
     * @return the transaction
     */
    Tx begin(RollbackListener listener, int timeoutMillis,
             int ownerId, IsolationLevel isolationLevel, boolean readOnly);

    /**
     * Commit all transactions that are in the committed state, and
     * rollback all open transactions.
     */
    void endLeftoverTransactions();

    ArrayList<InDoubtTransaction> getInDoubtTransactions();

    /**
     * Prepare a transaction.
     *
     * @param session the session
     * @param transactionName the transaction name (may be null)
     */
    void prepareCommit(SessionLocal session, String transactionName);

    /**
     * Get table by table name.
     *
     * @param tableName table name
     * @return the table
     */
    StoreTable getTable(String tableName);

    /**
     * Remove all temporary maps.
     * @param session the session
     * @param objectIds the ids of the objects to keep
     */
    void removeTemporaryMaps(SessionLocal session, BitSet objectIds);

    /**
     * Store all pending changes.
     */
    void flush();

    /**
     * Force the changes to disk.
     */
    void sync();

    void backup(ZipOutputStream out) throws IOException;

    /**
     * Start collecting statistics.
     */
    void statisticsStart();

     /**
     * Stop collecting statistics.
     *
     * @return the statistics
     */
     Map<String, Integer> statisticsEnd();

    void populateInfo(BiConsumer<String, String> consumer);

    Throwable getPanicException();

    long getFileReadCount();

    long getFileWriteCount();

    long getFileSize();

    int getCacheSize();

    int getCacheSizeUsed();

    /**
     * Get the auto-commit delay.
     *
     * @return the delay in milliseconds, or 0 if auto-commit is disabled.
     */
    int getAutoCommitDelay();

    /**
     * Set the maximum delay in milliseconds to auto-commit changes.
     * <p>
     * To disable auto-commit, set the value to 0. In this case, changes are
     * only committed when explicitly calling commit.
     * <p>
     * The default is 1000, meaning all changes are committed after at most one
     * second.
     *
     * @param millis the maximum delay
     */
    void setAutoCommitDelay(int millis);

    int getRetentionTime();

    /**
     * How long to retain old, persisted chunks, in milliseconds. Chunks that
     * are older may be overwritten once they contain no live data.
     * <p>
     * The default value is 45000 (45 seconds) when using the default file
     * store. It is assumed that a file system and hard disk will flush all
     * write buffers within this time. Using a lower value might be dangerous,
     * unless the file system and hard disk flush the buffers earlier. To
     * manually flush the buffers, use
     * <code>MVStore.getFile().force(true)</code>, however please note that
     * according to various tests this does not always work as expected
     * depending on the operating system and hardware.
     * <p>
     * The retention time needs to be long enough to allow reading old chunks
     * while traversing over the entries of a map.
     * <p>
     * This setting is not persisted.
     *
     * @param ms how many milliseconds to retain old chunks (0 to overwrite them
     *            as early as possible)
     */
    void setRetentionTime(int ms);

    /**
     * Set the maximum memory to be used by the cache.
     *
     * @param kb the maximum size in KB
     */
    void setCacheSize(int kb);

    ResultExternal createResultExternal(Database db, Expression[] expressions, boolean distinct,
                                        int[] distinctIndexes, int visibleColumnCount, int resultColumnCount,
                                        SortOrder sort);

    default boolean isSingleWriter() {
        return false;
    }

}
