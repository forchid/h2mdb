/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.storage.tx;

import org.h2.engine.IsolationLevel;
import org.h2.mvstore.type.DataType;
import org.h2.storage.StoreMap;
import org.h2.value.VersionedValue;

import java.util.HashSet;
import java.util.Map;

/**
 * A transaction abstraction of MVTransaction or MDBTransaction etc.
 */
public interface Tx {

    /**
     * The status of a closed transaction (committed or rolled back).
     */
    int STATUS_CLOSED = 0;

    /**
     * The status of an open transaction.
     */
    int STATUS_OPEN = 1;

    /**
     * The status of a prepared transaction.
     */
    int STATUS_PREPARED = 2;

    /**
     * The status of a transaction that has been logically committed or rather
     * marked as committed, because it might be still listed among prepared,
     * if it was prepared for commit. Undo log entries might still exist for it
     * and not all the transaction changes within maps are re-written as committed yet.
     * Nevertheless, those changes should be already viewed by other
     * transactions as committed.
     * This transaction's id can not be re-used until all of the above is completed
     * and transaction is closed.
     * A transactions can be observed in this state when the store was
     * closed while the transaction was not closed yet.
     * When opening a store, such transactions will automatically
     * be processed and closed as committed.
     */
    int STATUS_COMMITTED = 3;

    /**
     * Whether the tx is aborted or not. Must roll back the tx or the savepoint
     * if it's aborted, otherwise can't execute any statement except `SHUTDOWN`.
     *
     * @return true if the tx aborted.
     */
    default boolean isAborted() {
        return false;
    }

    default void markAborted() {
        // NOOP
    }

    /**
     * Get the ref count. Incrementing the count before a statement starts, and
     * decrementing the count after a statement ends. Finishing (commit or rollback)
     * the tx in autocommit mode after executing transactional statements when
     * the count reaches to 0. Specially this is designed in MDB tx engine for
     * lazy queries executions such as nested lazy queries.
     *
     * @return the ref count
     */
    long refCount();

    void incRefCount();

    long decRefCount();

    /**
     * Prepare the transaction. Afterward, the transaction can only be
     * committed or completely rolled back.
     */
    void prepare();

    /**
     * Commit the transaction. Afterward, this transaction is closed.
     */
    void commit();

    /**
     * Roll the transaction back. Afterward, this transaction is closed.
     */
    void rollback();

    /**
     * Roll back to the given savepoint. This is only allowed if the
     * transaction is open.
     *
     * @param savepointId the savepoint id
     */
    void rollbackToSavepoint(long savepointId);

    /**
     * Create a new savepoint.
     *
     * @return the savepoint id
     */
    long setSavepoint();

    /**
     * Returns whether statement dependencies are currently set.
     *
     * @return whether statement dependencies are currently set
     */
    boolean hasStatementDependencies();

    /**
     * Mark an entry into a new SQL statement execution within this transaction.
     *
     * @param maps
     *            set of maps used by transaction or statement is about to be executed
     */
    void markStatementStart(HashSet<StoreMap<Object, VersionedValue<Object>>> maps);

    /**
     * Mark an exit from SQL statement execution within this transaction.
     */
    void markStatementEnd();

    int getStatus();

    /**
     * Determine if any database changes were made as part of this transaction.
     *
     * @return true if there are changes to commit, false otherwise
     */
    boolean hasChanges();

    int getBlockerId();

    long getSequenceNum();

    void setName(String name);

    String getName();

    /**
     * Returns the isolation level of this transaction.
     *
     * @return the isolation level of this transaction
     */
    IsolationLevel getIsolationLevel();

    boolean isReadCommitted();

    /**
     * Whether this transaction has isolation level READ_COMMITTED or below.
     * @return true if isolation level is READ_COMMITTED or READ_UNCOMMITTED
     */
    boolean allowNonRepeatableRead();

    /**
     * Sets the new lock timeout.
     *
     * @param timeoutMillis the new lock timeout in milliseconds
     */
    void setTimeoutMillis(int timeoutMillis);

    default boolean isReadOnly() {
        return false;
    }

    /**
     * Open the map to store the data.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name the name of the map
     * @param keyType the key data type
     * @param valueType the value data type
     * @return the transaction map
     */
    <K, V> Map<K, V> openMap(String name, DataType<K> keyType, DataType<V> valueType);

    /**
     * Open a data map.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name the name of the map
     * @return the transaction map
     */
     default <K, V> Map<K, V> openMap(String name) {
         return openMap(name, null, null);
     }

}
