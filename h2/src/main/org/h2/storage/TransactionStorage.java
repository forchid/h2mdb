/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.storage;

import org.h2.mvstore.type.DataType;

/**
 * A storage that supports concurrent MVCC read-committed transactions.
 */
public abstract class TransactionStorage implements AutoCloseable {

    /**
     * Check whether a given map exists.
     *
     * @param name the map name
     * @return true if it exists
     */
    public abstract boolean hasMap(String name);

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
    public abstract <K,V> StorageMap<K, V> openMap(String name, DataType<K> keyType, DataType<V> valueType);

}
