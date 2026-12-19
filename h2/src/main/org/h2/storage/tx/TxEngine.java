/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.storage.tx;

import org.h2.engine.IsolationLevel;
import org.h2.mvstore.type.DataType;
import org.h2.storage.StoreMap;
import org.h2.util.Utils;

/**
 * A storage engine that supports MVCC read-committed transactions.
 */
public interface TxEngine extends AutoCloseable {

    /**
     * Hard limit on the number of concurrently opened transactions
     */
    int MAX_OPEN_TRANSACTIONS = Utils.getProperty("h2.maxOpenTransactions", 1023);


    /**
     * Initialize the store without any RollbackListener.
     * @see #init(RollbackListener)
     */
    default void init() {
        init(RollbackListener.NONE);
    }

    /**
     * Initialize the store. This is needed before a transaction can be opened.
     * If the transaction store is corrupt, this method can throw an exception,
     * in which case the store can only be used for reading.
     *
     * @param listener to notify about transaction rollback
     */
    void init(RollbackListener listener);

    default boolean supportsAbortedTx() {
        return false;
    }

    /**
     * Check whether a given map exists.
     *
     * @param name the map name
     * @return true if it exists
     */
    boolean hasMap(String name);

    /**
     * Open the map with the given name.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name the map name
     * @param keyType the key type
     * @param valueType the value type
     * @return the map
     */
    <K, V> StoreMap<K, V> openMap(String name, DataType<K> keyType, DataType<V> valueType);

    /**
     * Set the maximum transaction id, after which ids are re-used. If the old
     * transaction is still in use when re-using an old id, the new transaction
     * fails.
     *
     * @param max the maximum id
     */
    void setMaxTransactionId(int max);

    /**
     * Begin a new transaction.
     *
     * @return the transaction
     */
    Tx begin();

    /**
     * Begin a new transaction.
     * @param listener to be notified in case of a rollback
     * @param timeoutMillis to wait for a blocking transaction
     * @param ownerId of the owner (Session?) to be reported by getBlockerId
     * @param isolationLevel of new transaction
     * @param readOnly of new transaction
     * @return the transaction
     */
     Tx begin(RollbackListener listener, int timeoutMillis, int ownerId,
              IsolationLevel isolationLevel, boolean readOnly);

}
