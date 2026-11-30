/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore;

import org.h2.mvstore.DataUtils;
import org.h2.mvstore.WriteBuffer;
import org.h2.mvstore.type.DataType;
import org.h2.mvstore.type.ObjectDataType;
import org.h2.storage.StoreMap;
import org.lmdbjava.*;

import java.nio.ByteBuffer;
import java.util.*;

/**
 * A stored transaction map.
 * <p>
 * All read and write operations can happen concurrently with all other
 * operations, without risk of corruption.
 *
 * @param <K> the key class
 * @param <V> the value class
 */
public class MDBMap<K, V> extends AbstractMap<K, V> implements StoreMap<K, V> {

    static final int STATE_NORMAL = 0x00;
    static final int STATE_DELETING = 0x01;
    static final int STATE_DELETED = 0x02;
    static final int STATE_VOLATILE = 0x10;

    /**
     * The store.
     */
    public final MDBStore store;
    private final Dbi<?> dbi;

    private final String name;
    private final DataType<K> keyType;
    private final DataType<V> valueType;

    // These fields only changed in writer txn.
    private int state = STATE_NORMAL;
    private boolean volatileChanged;
    private boolean dirty;
    private boolean readOnly;

    // constructor for cloneIt()
    @SuppressWarnings("CopyConstructorMissesField")
    protected MDBMap(MDBMap<K, V> source) {
        this(source.store, source.keyType, source.valueType, source.name, source.dbi);
    }

    protected MDBMap(Map<String, Object> config, DataType<K> keyType, DataType<V> valueType) {
        this((MDBStore) config.get("store"), keyType, valueType, (String)config.get("name"),
                (Dbi<?>)config.get("dbi"));
    }

    private MDBMap(MDBStore store, DataType<K> keyType, DataType<V> valueType, String name,
                   Dbi<?> dbi) {
        this.store = store;
        this.name = name;
        this.keyType = keyType;
        this.valueType = valueType;
        this.dbi = dbi;
    }

    /**
     * Get the key type.
     *
     * @return the key type
     */
    public final DataType<K> getKeyType() {
        return keyType;
    }

    /**
     * Get the value type.
     *
     * @return the value type
     */
    public final DataType<V> getValueType() {
        return valueType;
    }

    static ByteBuffer buffer(Object bytesObj) {
        if (bytesObj instanceof ByteBuffer) {
            return ((ByteBuffer) bytesObj);
        } else {
            return ByteBuffer.wrap((byte[])bytesObj);
        }
    }

    K readKey(Object bytesObj) {
        return this.keyType.read(buffer(bytesObj));
    }

    V readValue(Object bytesObj) {
        return bytesObj == null? null: this.valueType.read(buffer(bytesObj));
    }

    <B> B writeKey(K key, Dbi<B> dbi) {
        WriteBuffer buffer = new WriteBuffer(64);
        buffer.clear();
        this.keyType.write(buffer, key);
        buffer.getBuffer().flip();
        return serializeKv(buffer, dbi);
    }

    <B> B writeValue(V value, Dbi<B> dbi) {
        WriteBuffer buffer = new WriteBuffer(8192);
        buffer.clear();
        this.valueType.write(buffer, value);
        buffer.getBuffer().flip();
        return serializeKv(buffer, dbi);
    }

    @SuppressWarnings("unchecked")
    <B> B serializeKv(WriteBuffer kvBuffer, Dbi<B> dbi) {
        if (this.store.getBufferClass() == byte[].class) {
            byte[] bytes = new byte[kvBuffer.limit()];
            kvBuffer.get(bytes);
            return (B)bytes;
        } else {
            ByteBuffer bb = ByteBuffer.allocateDirect(kvBuffer.limit());
            bb.put(kvBuffer.getBuffer()).flip();
            return (B)bb;
        }
    }

    @Override
    public final Set<Entry<K, V>> entrySet() {
        checkStoreNotClosed();
        return new AbstractSet<>() {
            @Override
            public Iterator<Entry<K, V>> iterator() {
                Cursor<?> cursor = openCursor(MDBMap.this.dbi);
                DataType<K> keyType = MDBMap.this.keyType;
                DataType<V> valueType = MDBMap.this.valueType;

                return new Iterator<>() {

                    @Override
                    public boolean hasNext() {
                        boolean failed = true;
                        try {
                            boolean has = cursor.next();
                            if (!has) cursor.close();
                            failed = false;
                            return has;
                        } finally {
                            if (failed) cursor.close();
                        }
                    }

                    @Override
                    public Entry<K, V> next() {
                        boolean failed = true;
                        try {
                            K k = keyType.read(buffer(cursor.key()));
                            V v = valueType.read(buffer(cursor.val()));
                            Entry<K, V> item = new SimpleImmutableEntry<>(k, v);
                            failed = false;
                            return item;
                        } finally {
                            if (failed) cursor.close();
                        }
                    }

                    @Override
                    public void remove() {
                        cursor.delete();
                    }
                };
            }

            @Override
            public int size() {
                return MDBMap.this.size();
            }

            @Override
            public boolean contains(Object o) {
                return MDBMap.this.containsKey(o);
            }
        };
    }

    private <B> Cursor<B> openCursor(Dbi<B> dbi) {
        Txn<B> tx = currentTxn(dbi);
        return dbi.openCursor(tx);
    }

    @Override
    public String getName() {
        return this.name;
    }

    /**
     * Get the number of entries, as integer. {@link Integer#MAX_VALUE} is
     * returned if there are more entries than it can hold.
     *
     * @return the number of entries, as an integer
     * @see #sizeAsLong()
     */
    @Override
    public final int size() {
        long size = sizeAsLong();
        return size > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) size;
    }

    @Override
    public long sizeAsLong() {
        checkStoreNotClosed();
        long size = 0;
        try (Cursor<?> cursor = openCursor(this.dbi)) {
            while (cursor.next()) {
                size++;
            }
        }
        return size;
    }

    @Override
    public Iterator<K> keyIterator(K from) {
        return cursor(from, null, false);
    }

    /**
     * Iterate over a number of keys in reverse order
     *
     * @param from the first key to return
     * @return the iterator
     */
    public final Iterator<K> keyIteratorReverse(K from) {
        return cursor(from, null, true);
    }

    @Override
    public K firstKey() {
        checkStoreNotClosed();
        try (Cursor<?> cursor = openCursor(this.dbi)) {
            if (cursor.first()) {
                return readKey(cursor.key());
            } else {
                return null;
            }
        }
    }

    @Override
    public K lastKey() {
        checkStoreNotClosed();
        try (Cursor<?> cursor = openCursor(this.dbi)) {
            if (cursor.last()) {
                return readKey(cursor.key());
            } else {
                return null;
            }
        }
    }

    /**
     * Get the smallest key that is larger or equal to this key.
     *
     * @param key the key
     * @return the result
     */
    @Override
    public K ceilingKey(K key) {
        return getMinMax(key, false, false);
    }

    /**
     * Get the largest key that is smaller or equal to this key.
     *
     * @param key the key
     * @return the result
     */
    public final K floorKey(K key) {
        return getMinMax(key, true, false);
    }

    /**
     * Get the largest key that is smaller than the given key, or null if no
     * such key exists.
     *
     * @param key the key
     * @return the result
     */
    public final K lowerKey(K key) {
        return getMinMax(key, true, true);
    }

    /**
     * Get the smallest key that is larger than the given key (next key in ascending order),
     * or null if no such key exists.
     *
     * @param key the key
     * @return the result
     */
    public final K higherKey(K key) {
        return getMinMax(key, false, true);
    }

    @Override
    public List<K> keyList() {
        checkStoreNotClosed();
        return new AbstractList<>() {
            @Override
            public K get(int index) {
                return getKey(index);
            }

            @Override
            public int size() {
                return MDBMap.this.size();
            }

            @Override
            @SuppressWarnings("unchecked")
            public int indexOf(Object key) {
                return (int) getKeyIndex((K) key);
            }

        };
    }

    /**
     * Get the key at the given index.
     *
     * @param index the index
     * @return the key
     */
    public final K getKey(long index) {
        if (index < 0) {
            return null;
        }

        checkStoreNotClosed();
        try (Cursor<?> cursor = openCursor(this.dbi)) {
            long i = 0L;
            while (cursor.next()) {
                if (i++ == index) {
                    return readKey(cursor.key());
                }
            }
        }

        return null;
    }

    /**
     * Get the index of the given key in the map.
     * <p>
     * If the key was found, the returned value is the index in the key array.
     * If not found, the returned value is negative, where -1 means the provided
     * key is smaller than any keys.
     *
     * @param key the key
     * @return the index
     */
    public final long getKeyIndex(K key) {
        long i = -1;
        if (key == null) {
            return i;
        }

        checkStoreNotClosed();
        boolean f = containsKey(key);
        try (CursorIterable<?> cursor = iterateAtMost(this.dbi, key)) {
            for (CursorIterable.KeyVal<?> ignore : cursor) {
                i++;
            }
            if (!f && i != -1) i = -i;
        }

        return i;
    }

    private <B> CursorIterable<B> iterateAtMost(Dbi<B> dbi, K key) {
        KeyRange<B> r = KeyRange.atMost(writeKey(key, dbi));
        Txn<B> tx = currentTxn(dbi);
        return dbi.iterate(tx, r);
    }

    /**
     * Get the value for the given key, or null if not found.
     *
     * @param key the key
     * @return the value, or null if not found
     * @throws ClassCastException if type of the specified key is not compatible with this map
     */
    @Override
    public V get(Object key) {
        checkStoreNotClosed();
        Object value = doGet(key, this.dbi);
        return value == null? null: this.valueType.read(buffer(value));
    }

    @SuppressWarnings("unchecked")
    private <B> B doGet(Object key, Dbi<B> dbi) {
        return dbi.get(currentTxn(dbi), writeKey((K)key, dbi));
    }

    private void markDirty() {
        if (!this.dirty) {
            this.dirty = true;
            this.store.markDirty(this);
        }
    }

    void cleanDirty() {
        this.dirty = false;
    }

    @Override
    public V put(K key, V value) {
        V old = get(key);
        doPut(key, value, this.dbi);
        return old;
    }

    private <B> void doPut(K key, V value, Dbi<B> dbi) {
        B k = writeKey(key, dbi);
        B v = writeValue(value, dbi);
        dbi.put(currentTxn(dbi), k, v);
    }

    /**
     * Appends the given key/data pair to the end of this map. This method
     * allows fast bulk loading when keys are already known to be in the
     * correct order. Loading unsorted keys with this method will cause
     * a {@link Dbi.KeyNotFoundException} error.
     *
     * @param key should be higher in map's order than any existing key
     * @param value to be appended
     */
    @Override
    public void append(K key, V value) {
        checkStoreNotClosed();
        doAppend(key, value, this.dbi);
    }

    private <B> void doAppend(K key, V value, Dbi<B> dbi) {
        B k = writeKey(key, dbi);
        B v = writeValue(value, dbi);
        dbi.put(currentTxn(dbi), k, v, PutFlags.MDB_APPEND);
    }

    @Override
    public V putIfAbsent(K key, V value) {
        V old = get(key);
        if (old == null) {
            doPut(key, value, this.dbi);
            return null;
        } else {
            return old;
        }
    }

    /**
     * Remove a key-value pair, if the key exists.
     *
     * @param key the key (may not be null)
     * @return the old value if the key existed, or null otherwise
     * @throws ClassCastException if type of the specified key is not compatible with this map
     */
    @Override
    public V remove(Object key) {
        checkStoreNotClosed();
        return doRemove(key, this.dbi);
    }

    @SuppressWarnings("unchecked")
    private <B> V doRemove(Object key, Dbi<B> dbi) {
        Txn<B> tx = currentTxn(dbi);
        B k = writeKey((K)key, dbi);
        B v = dbi.get(tx, k);
        if (v != null) {
            V val = readValue(v);
            dbi.delete(tx, k);
            return val;
        } else {
            return null;
        }
    }

    /**
     * Remove a key-value pair, if the key exists and the value equal to the existing value.
     *
     * @param key the key (may not be null)
     * @return true if the key existed, or false
     * @throws ClassCastException if type of the specified key is not compatible with this map
     */
    @Override
    public boolean remove(Object key, Object value) {
        checkStoreNotClosed();
        return doRemove(key, value, this.dbi);
    }

    @SuppressWarnings("unchecked")
    private <B> boolean doRemove(Object key, Object value, Dbi<B> dbi) {
        B k = writeKey((K)key, dbi);
        Txn<B> tx = currentTxn(dbi);
        B v = dbi.get(tx, k);
        if (v != null && this.valueType.compare(readValue(v), (V)value) == 0) {
            return dbi.delete(tx, k);
        } else {
            return false;
        }
    }

    @Override
    public boolean replace(K key, V oldValue, V newValue) {
        checkStoreNotClosed();
        return doReplace(key, oldValue, newValue, this.dbi);
    }

    private <B> boolean doReplace(K key, V oldValue, V newValue, Dbi<B> dbi) {
        B k = writeKey(key, dbi);
        Txn<B> tx = currentTxn(dbi);
        B v = dbi.get(tx, k);
        if (v != null && this.valueType.compare(readValue(v), oldValue) == 0) {
            return dbi.put(tx, k, writeValue(newValue, dbi));
        } else {
            return false;
        }
    }

    @Override
    public V replace(K key, V value) {
        checkStoreNotClosed();
        return doReplace(key, value, this.dbi);
    }

    private <B> V doReplace(K key, V value, Dbi<B> dbi) {
        Txn<B> tx = currentTxn(dbi);
        B k = writeKey(key, dbi);
        B old = dbi.get(tx, k);
        if (old != null) {
            V val = readValue(old);
            dbi.put(tx, k, writeValue(value, dbi));
            return val;
        } else {
            return null;
        }
    }

    @Override
    public boolean containsKey(Object key) {
        if (key == null) {
            return false;
        }
        checkStoreNotClosed();
        return doContainsKey(key, this.dbi);
    }

    private <B> boolean doContainsKey(Object key, Dbi<B> dbi) {
        @SuppressWarnings("unchecked")
        B k = writeKey((K)key, dbi);
        Txn<B> tx = currentTxn(dbi);
        return dbi.get(tx, k) != null;
    }

    @Override
    public void clear() {
        checkStoreNotClosed();
        drop(false);
    }

    /**
     * Get the smallest or largest key using the given bounds.
     *
     * @param key the key
     * @param min whether to retrieve the smallest key
     * @param excluding if the given upper/lower bound is exclusive
     * @return the key, or null if no such key exists
     */
    private K getMinMax(K key, boolean min, boolean excluding) {
        return doGetMinMax(key, min, excluding, this.dbi);
    }

    private <B> K doGetMinMax(K key, boolean min, boolean excluding, Dbi<B> dbi) {
        checkStoreNotClosed();
        if (min) {
            if (excluding) {
                KeyRange<B> keyRange = KeyRange.greaterThanBackward(writeKey(key, dbi));
                try (CursorIterable<B> cursor = dbi.iterate(currentTxn(dbi), keyRange)) {
                    for (CursorIterable.KeyVal<B> kv: cursor) {
                        return readKey(kv.key());
                    }
                }
            } else {
                try (MDBCursor<K, V> cursor = cursor(key, true)) {
                    if (cursor.hasNext()) {
                        return cursor.next();
                    }
                }
            }
        } else {
            if (excluding) {
                KeyRange<B> keyRange = KeyRange.greaterThan(writeKey(key, dbi));
                try (CursorIterable<B> cursor = dbi.iterate(currentTxn(dbi), keyRange)) {
                    for (CursorIterable.KeyVal<B> kv: cursor) {
                        return readKey(kv.key());
                    }
                }
            } else {
                try (MDBCursor<K, V> cursor = cursor(key)) {
                    if (cursor.hasNext()) {
                        return cursor.next();
                    }
                }
            }
        }

        return null;
    }

    /**
     * Get a cursor to iterate over a number of keys and values in the latest version of this map.
     *
     * @param from the first key to return
     * @return the cursor
     */
    public final MDBCursor<K, V> cursor(K from) {
        return cursor(from, null, false);
    }

    public final MDBCursor<K, V> cursor(K from, K to) {
        return cursor(from, to, false);
    }

    /**
     * Get a cursor to iterate over a number of keys and values in the latest version of this map.
     *
     * @param from the first key to return
     * @param to the last key to return
     * @param reverse if true, iterate in reverse (descending) order
     * @return the cursor
     */
    public final MDBCursor<K, V> cursor(K from, K to, boolean reverse) {
        return doCursor(from, to, reverse, this.dbi);
    }

    private <B> MDBCursor<K, V> doCursor(K from, K to, boolean reverse, Dbi<B> dbi) {
        checkStoreNotClosed();
        Txn<B> txn = currentTxn(dbi);
        B fromBytes = writeKey(from, dbi);

        KeyRange<B> keyRange;
        if (to == null) {
            keyRange = reverse?
                    KeyRange.atLeastBackward(fromBytes):
                    KeyRange.atLeast(fromBytes);
        } else {
            B toBytes = writeKey(to, dbi);
            keyRange = reverse?
                    KeyRange.closedBackward(fromBytes, toBytes):
                    KeyRange.closed(fromBytes, toBytes);
        }

        CursorIterable<B> cursor = dbi.iterate(txn, keyRange);
        boolean failed = true;
        try {
            MDBCursor<K, V> c = new MDBCursor<>(this, cursor);
            failed = false;
            return c;
        } finally {
            if (failed) cursor.close();
        }
    }

    public final MDBCursor<K, V> cursor(K from, boolean reverse) {
        return cursor(from, null, reverse);
    }

    @SuppressWarnings("unchecked")
    <B> Txn<B> currentTxn(Dbi<B> dbi) {
        return (Txn<B>)this.store.currentTxn();
    }

    void checkStoreNotClosed() {
        this.store.checkNotClosed();
    }

    /**
     * Clone the current map.
     *
     * @return clone of this.
     */
    protected MDBMap<K, V> cloneIt() {
        return new MDBMap<>(this);
    }

    /**
     * Get the map type. When opening an existing map, the map type must match.
     *
     * @return the map type
     */
    public String getType() {
        return null;
    }

    /**
     * Get the map metadata as a string.
     *
     * @param name the map name (or null)
     * @return the string
     */
    protected String asString(String name) {
        StringBuilder buff = new StringBuilder();
        if (name != null) {
            DataUtils.appendMap(buff, "name", name);
        }
        String type = getType();
        if (type != null) {
            DataUtils.appendMap(buff, "type", type);
        }
        return buff.toString();
    }

    /**
     * Clear the map content only.
     * <p>
     * Note: can't rollback if passing true to {@link Dbi#drop(Txn, boolean)}!
     * So need to clear the map's content, and tag it deleting when executing
     * {@link MDBStore#removeMap(MDBMap)} in the store.
     */
    void drop(boolean del) {
        doDrop(del, this.dbi);
    }

    private <B> void doDrop(boolean del, Dbi<B> dbi) {
        dbi.drop(currentTxn(dbi));
        if (del) setDeleting();
    }

    int calcNewState(int oldState, int stateBit, boolean isSet) {
        int newState;
        if (isSet) newState = oldState | stateBit;
        else newState = oldState & (~stateBit);
        return newState;
    }

    void setStateBit(int stateBit, boolean isSet) {
        this.state = calcNewState(this.state, stateBit, isSet);
    }

    /**
     * Set the volatile flag of the map.
     *
     * @param isVolatile the volatile flag
     */
    public final void setVolatile(boolean isVolatile) {
        int oldState = this.state;
        if (isVolatile != isVolatile(oldState)) {
            int newState = calcNewState(oldState, STATE_VOLATILE, isVolatile);
            this.store.saveState(this, newState);
            markDirty();
            this.state = newState;
            this.volatileChanged = true;
        }
    }

    /**
     * Whether this is volatile map, meaning that changes
     * are not persisted. By default, even if the store is not persisted,
     * maps are not volatile.
     *
     * @return whether this map is volatile
     */
    public final boolean isVolatile() {
        return isVolatile(this.state);
    }

    boolean isVolatileChanged() {
        return this.volatileChanged;
    }

    void rollbackState() {
        if (isDeleting()) {
            setStateBit(STATE_DELETING, false);
        }
        if (isVolatileChanged()) {
            setStateBit(STATE_VOLATILE, !isVolatile());
            this.volatileChanged = false;
        }
    }

    static boolean isVolatile(int state) {
        return (state & STATE_VOLATILE) != 0;
    }

    boolean isDeleting() {
        return (this.state & STATE_DELETING) != 0;
    }

    void setDeleting() {
        setStateBit(STATE_DELETING, true);
        markDirty();
    }

    boolean isDeleted() {
        return (this.state & STATE_DELETED) != 0;
    }

    void setDeleted() {
        setStateBit(STATE_DELETED, true);
    }

    int getState() {
        return this.state;
    }

    /**
     * Only used in {@link MDBStore#openMap(String, MapBuilder)}.
     * @param state the new state
     */
    void setState(int state) {
        this.state = state;
    }

    /**
     * A builder for maps.
     *
     * @param <M> the map type
     * @param <K> the key type
     * @param <V> the value type
     */
    public interface MapBuilder<M extends MDBMap<K, V>, K, V> {

        /**
         * Create a new map of the given type.
         * @param store which will own this map
         * @param config configuration
         *
         * @return the map
         */
        M create(MDBStore store, Map<String, Object> config);

        DataType<K> getKeyType();

        DataType<V> getValueType();

        void setKeyType(DataType<? super K> dataType);

        void setValueType(DataType<? super V> dataType);

    }

    /**
     * A builder for this class.
     *
     * @param <K> the key type
     * @param <V> the value type
     */
    public abstract static class BasicBuilder<M extends MDBMap<K, V>, K, V> implements MapBuilder<M, K, V> {

        private DataType<K> keyType;
        private DataType<V> valueType;

        /**
         * Create a new builder with the default key and value data types.
         */
        protected BasicBuilder() {
            // ignore
        }

        @Override
        public DataType<K> getKeyType() {
            return keyType;
        }

        @Override
        public DataType<V> getValueType() {
            return valueType;
        }

        @SuppressWarnings("unchecked")
        @Override
        public void setKeyType(DataType<? super K> keyType) {
            this.keyType = (DataType<K>)keyType;
        }

        @SuppressWarnings("unchecked")
        @Override
        public void setValueType(DataType<? super V> valueType) {
            this.valueType = (DataType<V>)valueType;
        }

        /**
         * Set the key data type.
         *
         * @param keyType the key type
         * @return this
         */
        public BasicBuilder<M, K, V> keyType(DataType<? super K> keyType) {
            setKeyType(keyType);
            return this;
        }

        /**
         * Set the value data type.
         *
         * @param valueType the value type
         * @return this
         */
        public BasicBuilder<M, K, V> valueType(DataType<? super V> valueType) {
            setValueType(valueType);
            return this;
        }

        @Override
        public M create(MDBStore store, Map<String, Object> config) {
            if (getKeyType() == null) {
                setKeyType(new ObjectDataType());
            }
            if (getValueType() == null) {
                setValueType(new ObjectDataType());
            }
            DataType<K> keyType = getKeyType();
            DataType<V> valueType = getValueType();
            config.put("store", store);
            config.put("key", keyType);
            config.put("val", valueType);
            return create(config);
        }

        /**
         * Create map from config.
         * @param config config map
         * @return new map
         */
        protected abstract M create(Map<String, Object> config);

    }

    /**
     * A builder for this class.
     *
     * @param <K> the key type
     * @param <V> the value type
     */
    public static class Builder<K, V> extends BasicBuilder<MDBMap<K, V>, K, V> {

        public Builder() {}

        @Override
        public Builder<K,V> keyType(DataType<? super K> dataType) {
            setKeyType(dataType);
            return this;
        }

        @Override
        public Builder<K, V> valueType(DataType<? super V> dataType) {
            setValueType(dataType);
            return this;
        }

        /**
         * Set up this Builder to produce MVMap, which can be used in append mode
         * by a single thread. Always single writer in LMDB.
         * @see MDBMap#append(Object, Object)
         * @return this Builder for chained execution
         */
        public Builder<K,V> singleWriter() {
            // Always single writer in LMDB
            return this;
        }

        @Override
        protected MDBMap<K, V> create(Map<String, Object> config) {
            config.put("singleWriter", true);
            Object type = config.get("type");
            if(type == null || type.equals("rtree")) {
                return new MDBMap<>(config, getKeyType(), getValueType());
            }
            throw new IllegalArgumentException("Incompatible map type");
        }
    }

    static final class TxMapBuilder<K,V> extends Builder<K,V> {

        private final MDBMap<String, DataType<?>> typeRegistry;
        @SuppressWarnings("rawtypes")
        private final DataType defaultDataType;

        TxMapBuilder(MDBMap<String, DataType<?>> typeRegistry, DataType<?> defaultDataType) {
            this.typeRegistry = typeRegistry;
            this.defaultDataType = defaultDataType;
        }

        private void registerDataType(DataType<?> dataType) {
            String key = getDataTypeRegistrationKey(dataType);
            typeRegistry.putIfAbsent(key, dataType);
        }

        static String getDataTypeRegistrationKey(DataType<?> dataType) {
            return Integer.toHexString(Objects.hashCode(dataType));
        }

        @SuppressWarnings("unchecked")
        @Override
        public MDBMap<K,V> create(MDBStore store, Map<String, Object> config) {
            DataType<K> keyType = getKeyType();
            if (keyType == null) {
                String keyTypeKey = (String) config.remove("key");
                if (keyTypeKey != null) {
                    keyType = (DataType<K>)typeRegistry.get(keyTypeKey);
                    if (keyType == null) {
                        String m = "Data type with hash "+ keyTypeKey + " can not be found";
                        throw new LmdbException(m);
                    }
                    setKeyType(keyType);
                }
            } else {
                registerDataType(keyType);
            }

            DataType<V> valueType = getValueType();
            if (valueType == null) {
                String valueTypeKey = (String) config.remove("val");
                if (valueTypeKey != null) {
                    valueType = (DataType<V>)typeRegistry.get(valueTypeKey);
                    if (valueType == null) {
                        String m = "Data type with hash "+ valueTypeKey + " can not be found";
                        throw new LmdbException(m);
                    }
                    setValueType(valueType);
                }
            } else {
                registerDataType(valueType);
            }

            if (getKeyType() == null) {
                setKeyType(defaultDataType);
                registerDataType(getKeyType());
            }
            if (getValueType() == null) {
                setValueType(defaultDataType);
                registerDataType(getValueType());
            }

            config.put("store", store);
            config.put("key", getKeyType());
            config.put("val", getValueType());
            return create(config);
        }

        @Override
        protected MDBMap<K,V> create(Map<String,Object> config) {
            if ("rtree".equals(config.get("type"))) {
                throw new UnsupportedOperationException();
            }
            return new TMVMap<>(config, getKeyType(), getValueType());
        }

        private static final class TMVMap<K,V> extends MDBMap<K,V> {
            private final String type;

            TMVMap(Map<String, Object> config, DataType<K> keyType, DataType<V> valueType) {
                super(config, keyType, valueType);
                type = (String)config.get("type");
            }

            private TMVMap(MDBMap<K, V> source) {
                super(source);
                type = source.getType();
            }

            @Override
            protected MDBMap<K, V> cloneIt() {
                return new TMVMap<>(this);
            }

            @Override
            public String getType() {
                return type;
            }

            @Override
            protected String asString(String name) {
                StringBuilder buff = new StringBuilder();
                buff.append(super.asString(name));
                DataUtils.appendMap(buff, "key", getDataTypeRegistrationKey(getKeyType()));
                DataUtils.appendMap(buff, "val", getDataTypeRegistrationKey(getValueType()));
                return buff.toString();
            }
        }
    }

}
