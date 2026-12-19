/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore;

import org.h2.mvstore.DataUtils;
import org.h2.mvstore.WriteBuffer;
import org.h2.mvstore.type.BasicDataType;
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
public abstract class MDBMap<K, V> extends AbstractMap<K, V> implements StoreMap<K, V> {

    protected MDBMap() {
        // NOOP
    }

    /**
     * Get the key type.
     *
     * @return the key type
     */
    public abstract DataType<K> getKeyType();

    /**
     * Get the value type.
     *
     * @return the value type
     */
    public abstract DataType<V> getValueType();

    @Override
    public abstract EntrySet<K, V> entrySet();

    public abstract Entry<K, V> firstEntry();

    public abstract Entry<K, V> lastEntry();

    public abstract K floorKey(K key);

    public abstract K higherKey(K key);

    public abstract K lowerKey(K key);

    public abstract K getKey(long index);

    public abstract long getKeyIndex(K key);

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

    public final MDBCursor<K, V> cursor(K from, boolean reverse) {
        return cursor(from, null, reverse);
    }

    /**
     * Get a cursor to iterate over a number of keys and values in the latest version of this map.
     *
     * @param from the first key to return
     * @param to the last key to return
     * @param reverse if true, iterate in reverse (descending) order
     * @return the cursor
     */
    public MDBCursor<K, V> cursor(K from, K to, boolean reverse) {
        return doCursor(from, to, reverse, false);
    }

    /**
     * Iterate over the all keys of this map.
     */
    public MDBKeyCursor<K> keyIterator() {
        return keyIterator(null, null);
    }

    /**
     * Iterate over a number of keys
     *
     * @param from the first key to return
     * @return the iterator
     */
    public MDBKeyCursor<K> keyIterator(K from) {
        return keyIterator(from, null);
    }

    /**
     * Iterate over a number of keys.
     *
     * @param from the first key to return
     * @param to the last key to return
     * @return the iterator
     */
    public MDBKeyCursor<K> keyIterator(K from, K to) {
        return doCursor(from, to, false, true);
    }

    /**
     * Iterate over a number of keys.
     *
     * @param from the first key to return
     * @param to the last key to return
     * @param reverse if true, iterate in reverse (descending) order
     * @return the iterator
     */
    public MDBKeyCursor<K> keyIterator(K from, K to, boolean reverse) {
        return doCursor(from, to, reverse, true);
    }

    /**
     * Iterate over a number of keys in reverse order
     *
     * @param from the first key to return
     * @return the iterator
     */
    public MDBKeyCursor<K> keyIteratorReverse(K from) {
        return doCursor(from, null, true, true);
    }

    protected abstract MDBCursor<K, V> doCursor(K from, K to, boolean reverse, boolean onlyKey);

    @Override
    public abstract boolean isEmpty();

    @Override
    public int size() {
        long size = sizeAsLong();
        return size > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) size;
    }

    public abstract long sizeAsLong();

    /**
     * Get the size of the raw map. This includes uncommitted entries, and
     * transiently removed entries, so it is the maximum number of entries.
     *
     * @return the maximum size
     */
    public long sizeAsLongMax() {
        return sizeAsLong();
    }

    public abstract void setVolatile(boolean isVolatile);

    public abstract boolean isVolatile();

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

    @Override
    public final String toString() {
        return asString(getName());
    }

    @Override
    public boolean equals(Object o) {
        return this == o;
    }

    @Override
    public int hashCode() {
        String name = getName();
        return name == null? 37: name.hashCode();
    }

    /**
     * Get the map type. When opening an existing map, the map type must match.
     *
     * @return the map type
     */
    public String getType() {
        return null;
    }

    abstract Cursor<?> openCursor();

    abstract int getStateFlags();
    abstract void setStateFlags(int stateFlags);
    abstract void rollbackState();

    abstract boolean isDeleting();
    abstract void setDeleted();
    abstract boolean isDeleted();

    abstract void setLocal(boolean local);
    abstract boolean isLocal();

    abstract void markDirty(long newEntries);
    abstract void cleanDirty();

    /**
     * Clear the map content only.
     * <p>
     * Note: can't rollback if passing true to {@link Dbi#drop(Txn, boolean)}!
     * So need to clear the map's content, and tag it deleting when executing
     * {@link MDBStore#removeMap(MDBMap)} in the store.
     */
    abstract void drop(boolean del);

    /**
     * The default impl for MDB map.
     *
     * @param <K> the key class
     * @param <V> the value class
     */
    public static class DefaultMap<K, V> extends MDBMap<K, V> {

        static final int STATE_NORMAL   = 0x00;
        static final int STATE_DELETING = 0x01;
        static final int STATE_DELETED  = 0x02;
        static final int STATE_VOLATILE = 0x04;
        static final int STATE_DIRTY    = 0x08;

        /**
         * The store.
         */
        private final MDBStore store;
        private final Dbi<?> dbi;

        private final String name;
        private final DataType<K> keyType;
        private final DataType<V> valueType;

        // These fields only changed in writer txn.
        private volatile int stateFlags = STATE_NORMAL;
        private volatile boolean volatileChanged;
        // `local` is only set when this map is volatile, not empty and opened
        // in read-only txn, so it can't be shared by other txn.
        private boolean local;

        // constructor for cloneIt() etc.
        @SuppressWarnings("CopyConstructorMissesField")
        protected DefaultMap(DefaultMap<K, V> source) {
            this(source.store, source.keyType, source.valueType, source.name, source.dbi);
        }

        protected DefaultMap(Map<String, Object> config, DataType<K> keyType, DataType<V> valueType) {
            this((MDBStore) config.get("store"), keyType, valueType, (String)config.get("name"),
                    (Dbi<?>)config.get("dbi"));
        }

        private DefaultMap(MDBStore store, DataType<K> keyType, DataType<V> valueType,
                           String name, Dbi<?> dbi) {
            this.store = store;
            this.dbi = dbi;
            this.name = name;
            this.keyType = keyType;
            this.valueType = valueType;
        }

        @Override
        public String getName() {
            return this.name;
        }

        /**
         * Get the key type.
         *
         * @return the key type
         */
        @Override
        public final DataType<K> getKeyType() {
            return this.keyType;
        }

        /**
         * Get the value type.
         *
         * @return the value type
         */
        @Override
        public final DataType<V> getValueType() {
            return this.valueType;
        }

        K readKey(Object bytesObj) {
            return this.keyType.read(buffer(bytesObj));
        }

        V readValue(Object bytesObj) {
            return bytesObj == null? null: this.valueType.read(buffer(bytesObj));
        }

        <B> B writeKey(K key, Dbi<B> dbi) {
            WriteBuffer buffer = this.store.localBuffer();
            this.keyType.write(buffer, key);
            buffer.getBuffer().flip();
            return serializeKv(buffer, dbi);
        }

        <B> B writeValue(V value, Dbi<B> dbi) {
            WriteBuffer buffer = this.store.localBuffer();
            this.valueType.write(buffer, value);
            buffer.getBuffer().flip();
            return serializeKv(buffer, dbi);
        }

        @SuppressWarnings("unchecked")
        <B> B serializeKv(WriteBuffer kvBuffer, Dbi<B> dbi) {
            if (this.store.getBufferClass() == byte[].class) {
                byte[] bytes = new byte[kvBuffer.limit()];
                kvBuffer.get(bytes);
                return (B) bytes;
            } else {
                ByteBuffer bb = ByteBuffer.allocateDirect(kvBuffer.limit());
                bb.put(kvBuffer.getBuffer()).flip();
                return (B) bb;
            }
        }

        @Override
        public EntrySet<K, V> entrySet() {
            checkStoreNotClosed();
            if (isDummy()) {
                return new EmptyEntrySet<>();
            } else {
                return new EntrySet<>(this);
            }
        }

        @Override
        Cursor<?> openCursor() {
            return openCursor(this.dbi);
        }

        private <B> Cursor<B> openCursor(Dbi<B> dbi) {
            Txn<B> tx = currentTxn(dbi);
            return dbi.openCursor(tx);
        }

        @Override
        public boolean isEmpty() {
            try (Cursor<?> c = openCursor(this.dbi)) {
                return !c.next();
            }
        }

        /**
         * Get the number of entries, as integer. {@link Integer#MAX_VALUE} is
         * returned if there are more entries than it can hold.
         *
         * @return the number of entries, as an integer
         * @see #sizeAsLong()
         */
        @Override
        public int size() {
            if (isDummy()) {
                return 0;
            }

            long size = sizeAsLong();
            return size > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) size;
        }

        @Override
        public long sizeAsLong() {
            checkStoreNotClosed();
            if (isDummy()) {
                return 0;
            }

            if (isStateMap()) {
                long size = 0;
                try (Cursor<?> cursor = openCursor(this.dbi)) {
                    while (cursor.next()) {
                        size++;
                    }
                }
                return size;
            } else {
                return loadSize();
            }
        }

        boolean isStateMap() {
            return this.store.isStateMap(this.name);
        }

        void saveStateFlags(MDBMap<K,V> map, int stateFlags) {
            if (isStateMap()) {
                return;
            }

            long oldState = this.store.loadState(this);
            long newState = (oldState & (~0xffL)) | (stateFlags & 0xffL);
            this.store.saveState(map, newState);
        }

        long loadSize() {
            return this.store.loadState(this) >>> 8;
        }

        void incrSize(long delta) {
            if (isStateMap()) {
                return;
            }

            long oldState = this.store.loadState(this);
            long size = 0L;
            if (delta != Long.MIN_VALUE) {
                size = (oldState >>> 8) + delta;
            }
            if (size > 0xffffffffffffffL || size < 0L) {
                throw new SizeExceededException(this.name, size);
            }
            long newState = (size << 8) | (oldState & 0xffL);
            this.store.saveState(this, newState);
        }

        /**
         * Get the size of the raw map. This includes uncommitted entries,
         * so it is the maximum number of entries.
         *
         * @return the maximum size
         */
        @Override
        public long sizeAsLongMax() {
            return sizeAsLong();
        }

        @Override
        public K firstKey() {
            checkStoreNotClosed();
            if (isDummy()) {
                return null;
            }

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
            if (isDummy()) {
                return null;
            }

            try (Cursor<?> cursor = openCursor(this.dbi)) {
                if (cursor.last()) {
                    return readKey(cursor.key());
                } else {
                    return null;
                }
            }
        }

        @Override
        public Entry<K, V> firstEntry() {
            checkStoreNotClosed();
            if (isDummy()) {
                return null;
            }

            try (Cursor<?> cursor = openCursor(this.dbi)) {
                if (cursor.first()) {
                    K key = readKey(cursor.key());
                    V value = readValue(cursor.val());
                    return newEntry(key, value);
                } else {
                    return null;
                }
            }
        }

        @Override
        public Entry<K, V> lastEntry() {
            checkStoreNotClosed();
            if (isDummy()) {
                return null;
            }

            try (Cursor<?> cursor = openCursor(this.dbi)) {
                if (cursor.last()) {
                    K key = readKey(cursor.key());
                    V value = readValue(cursor.val());
                    return newEntry(key, value);
                } else {
                    return null;
                }
            }
        }

        static <K, V> Entry<K, V> newEntry(K key, V value) {
            return new AbstractMap.SimpleImmutableEntry<>(key, value);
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
        @Override
        public K floorKey(K key) {
            return getMinMax(key, true, false);
        }

        /**
         * Get the largest key that is smaller than the given key, or null if no
         * such key exists.
         *
         * @param key the key
         * @return the result
         */
        @Override
        public K lowerKey(K key) {
            return getMinMax(key, true, true);
        }

        /**
         * Get the smallest key that is larger than the given key (next key in ascending order),
         * or null if no such key exists.
         *
         * @param key the key
         * @return the result
         */
        @Override
        public K higherKey(K key) {
            return getMinMax(key, false, true);
        }

        @Override
        public List<K> keyList() {
            checkStoreNotClosed();
            if (isDummy()) {
                return Collections.emptyList();
            }

            return new AbstractList<>() {
                @Override
                public K get(int index) {
                    return getKey(index);
                }

                @Override
                public int size() {
                    return DefaultMap.this.size();
                }

                @Override
                public boolean isEmpty() {
                    return DefaultMap.this.isEmpty();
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
        @Override
        public K getKey(long index) {
            if (index < 0 || isDummy()) {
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
        @Override
        public long getKeyIndex(K key) {
            long i = -1;
            if (key == null || isDummy()) {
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
            if (isDummy()) {
                return null;
            }

            Object value = doGet(key, this.dbi);
            return value == null? null: this.valueType.read(buffer(value));
        }

        @SuppressWarnings("unchecked")
        private <B> B doGet(Object key, Dbi<B> dbi) {
            return dbi.get(currentTxn(dbi), writeKey((K)key, dbi));
        }

        @Override
        void markDirty(long newEntries) {
            boolean dirty = isDirty();
            incrSize(newEntries);
            this.store.markDirty(this, !dirty);
            if (!dirty) setDirty();
        }

        @Override
        void cleanDirty() {
            setStateBit(STATE_DIRTY, false);
        }

        @Override
        public V put(K key, V value) {
            V old = get(key);
            doPut(key, value, old != null, this.dbi);
            return old;
        }

        private <B> void doPut(K key, V value, boolean existing, Dbi<B> dbi) {
            B k = writeKey(key, dbi);
            B v = writeValue(value, dbi);
            dbi.put(currentTxn(dbi), k, v);
            markDirty(existing ? 0: 1);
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
            boolean isNew = dbi.put(currentTxn(dbi), k, v, PutFlags.MDB_APPEND);
            markDirty(isNew? 1: 0);
        }

        @Override
        public V putIfAbsent(K key, V value) {
            V old = get(key);
            if (old == null) {
                doPut(key, value, false, this.dbi);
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
                boolean isDel = dbi.delete(tx, k);
                markDirty(isDel ? -1: 0);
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
                boolean ok = dbi.delete(tx, k);
                markDirty(ok? -1: 0);
                return ok;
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
                boolean ok = dbi.put(tx, k, writeValue(newValue, dbi));
                markDirty(0);
                return ok;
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
                markDirty(0);
                return val;
            } else {
                return null;
            }
        }

        @Override
        public boolean containsKey(Object key) {
            checkStoreNotClosed();
            if (key == null || isDummy()) {
                return false;
            }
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
            if (isDummy()) {
                return null;
            }

            KeyRange<B> keyRange;
            if (min) {
                if (excluding) keyRange = KeyRange.greaterThanBackward(writeKey(key, dbi));
                else keyRange = KeyRange.atLeastBackward(writeKey(key, dbi));
            } else {
                if (excluding) keyRange = KeyRange.greaterThan(writeKey(key, dbi));
                else keyRange = KeyRange.atLeast(writeKey(key, dbi));
            }
            try (CursorIterable<B> cursor = dbi.iterate(currentTxn(dbi), keyRange)) {
                for (CursorIterable.KeyVal<B> kv: cursor) {
                    return readKey(kv.key());
                }
            }

            return null;
        }

        @Override
        protected MDBCursor<K, V> doCursor(K from, K to, boolean reverse, boolean onlyKey) {
            return doCursor(from, to, reverse, onlyKey, this.dbi);
        }

        private <B> MDBCursor<K, V> doCursor(K from, K to, boolean reverse, boolean onlyKey, Dbi<B> dbi) {
            checkStoreNotClosed();
            if (isDummy()) {
                return new MDBCursor<>(onlyKey);
            }

            KeyRange<B> keyRange;
            if (from == null && to == null) {
                keyRange = reverse? KeyRange.allBackward():
                                    KeyRange.all();
            } else if (from == null) {
                B toBytes = writeKey(to, dbi);
                keyRange = reverse? KeyRange.atMostBackward(toBytes):
                                    KeyRange.atMost(toBytes);
            } else {
                B fromBytes = writeKey(from, dbi);
                if (to == null) {
                    keyRange = reverse? KeyRange.atLeastBackward(fromBytes):
                                        KeyRange.atLeast(fromBytes);
                } else {
                    B toBytes = writeKey(to, dbi);
                    keyRange = reverse? KeyRange.closedBackward(fromBytes, toBytes):
                                        KeyRange.closed(fromBytes, toBytes);
                }
            }

            CursorIterable<B> cursor = dbi.iterate(currentTxn(dbi), keyRange);
            boolean failed = true;
            try {
                MDBCursor<K, V> c = new MDBCursor<>(this, cursor, onlyKey);
                failed = false;
                return c;
            } finally {
                if (failed) cursor.close();
            }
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
            return new DefaultMap<>(this);
        }

        /**
         * Clear the map content only.
         * <p>
         * Note: can't rollback if passing true to {@link Dbi#drop(Txn, boolean)}!
         * So need to clear the map's content, and tag it deleting when executing
         * {@link MDBStore#removeMap(MDBMap)} in the store.
         */
        @Override
        void drop(boolean del) {
            doDrop(del, this.dbi);
        }

        private <B> void doDrop(boolean del, Dbi<B> dbi) {
            dbi.drop(currentTxn(dbi));
            if (del) setDeleting();
            markDirty(Long.MIN_VALUE);
        }

        static int calcNewState(int oldState, int stateBit, boolean isSet) {
            int newState;
            if (isSet) newState = oldState | stateBit;
            else newState = oldState & (~stateBit);
            return newState;
        }

        void setStateBit(int stateBit, boolean isSet) {
            this.stateFlags = calcNewState(this.stateFlags, stateBit, isSet);
        }

        /**
         * Set the volatile flag of the map. There isn't any content in a volatile map
         * when opening it, but it can have entries after a txn committed.
         *
         * @param isVolatile the volatile flag
         */
        @Override
        public void setVolatile(boolean isVolatile) {
            int oldFlags = this.stateFlags;
            if (isVolatile != isVolatile(oldFlags)) {
                int newFlags = calcNewState(oldFlags, STATE_VOLATILE, isVolatile);
                saveStateFlags(this, newFlags);
                markDirty(0);
                this.stateFlags = newFlags;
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
        @Override
        public boolean isVolatile() {
            return isVolatile(this.stateFlags);
        }

        void flipVolatile() {
            setStateBit(STATE_VOLATILE, !isVolatile());
        }

        boolean isVolatileChanged() {
            return this.volatileChanged;
        }

        @Override
        void rollbackState() {
            if (isDeleting()) {
                cleanDeleting();
            }
            if (isVolatileChanged()) {
                flipVolatile();
                this.volatileChanged = false;
            }
            if (isDirty()) {
                cleanDirty();
            }
        }

        static boolean isVolatile(long state) {
            return (state & STATE_VOLATILE) != 0;
        }

        @Override
        boolean isDeleting() {
            return (this.stateFlags & STATE_DELETING) != 0;
        }

        void setDeleting() {
            setStateBit(STATE_DELETING, true);
        }

        void cleanDeleting() {
            setStateBit(STATE_DELETING, false);
        }

        @Override
        boolean isDeleted() {
            return (this.stateFlags & STATE_DELETED) != 0;
        }

        @Override
        void setDeleted() {
            setStateBit(STATE_DELETED, true);
        }

        boolean isDirty() {
            return (this.stateFlags & STATE_DIRTY) != 0;
        }

        void setDirty() {
            setStateBit(STATE_DIRTY, true);
        }

        @Override
        int getStateFlags() {
            return this.stateFlags;
        }

        /**
         * Only used in {@link MDBStore#openMap(String, MapBuilder)}.
         * @param stateFlags the new state flags
         */
        @Override
        void setStateFlags(int stateFlags) {
            this.stateFlags = stateFlags;
        }

        @Override
        void setLocal(boolean local) {
            this.local = local;
        }

        @Override
        boolean isLocal() {
            return this.local;
        }

        boolean isDummy() {
            if (this.local && isVolatile()) {
                Txn<?> tx = currentTxn(this.dbi);
                return tx.isReadOnly();
            } else {
                return false;
            }
        }

    }

    static ByteBuffer buffer(Object bytesObj) {
        if (bytesObj instanceof ByteBuffer) {
            return ((ByteBuffer) bytesObj);
        } else {
            return ByteBuffer.wrap((byte[])bytesObj);
        }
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
        public DefaultMap<K, V> create(MDBStore store, Map<String, Object> config) {
            return (DefaultMap<K, V>)super.create(store, config);
        }

        @Override
        protected DefaultMap<K, V> create(Map<String, Object> config) {
            config.put("singleWriter", true);
            Object type = config.get("type");
            if(type == null || type.equals("rtree")) {
                return new DefaultMap<>(config, getKeyType(), getValueType());
            }
            throw new IllegalArgumentException("Incompatible map type");
        }
    }

    public static class SizeExceededException extends LmdbException {

        private final long size;

        SizeExceededException(String name, long size) {
            super("MDBMap "+ name +" size "+ size);
            this.size = size;
        }

        public long getSize() {
            return this.size;
        }

    }

    @SuppressWarnings({"rawtypes","unchecked"})
    static MDBMap.Builder<Object, Object> createGenericMapBuilder() {
        return (MDBMap.Builder)new MDBMap.Builder<byte[],byte[]>().
                keyType(GenericDataType.INSTANCE).
                valueType(GenericDataType.INSTANCE);
    }

    /**
     * A data type that can read any data that is persisted, and converts it to
     * a byte array.
     */
    private static class GenericDataType extends BasicDataType<byte[]> {
        static GenericDataType INSTANCE = new GenericDataType();

        private GenericDataType() {}

        @Override
        public boolean isMemoryEstimationAllowed() {
            return false;
        }

        @Override
        public int getMemory(byte[] obj) {
            return obj == null ? 0 : obj.length * 8;
        }

        @Override
        public byte[][] createStorage(int size) {
            return new byte[size][];
        }

        @Override
        public void write(WriteBuffer buff, byte[] obj) {
            if (obj != null) {
                buff.put(obj);
            }
        }

        @Override
        public byte[] read(ByteBuffer buff) {
            int len = buff.remaining();
            if (len == 0) {
                return null;
            }
            byte[] data = new byte[len];
            buff.get(data);
            return data;
        }
    }

    public static class EntrySet<K, V> extends AbstractSet<Entry<K, V>> {

        final MDBMap<K, V> map;

        EntrySet(MDBMap<K, V> map) {
            this.map = map;
        }

        /**
         * Create an empty entry set.
         */
        protected EntrySet() {
            this(null);
        }

        @Override
        public EntryIterator<K, V> iterator() {
            return this.map == null?
                    new EmptyEntryIterator<>():
                    new EntryIterator<>(this);
        }

        @Override
        public int size() {
            return this.map == null? 0: this.map.size();
        }

        @Override
        public boolean isEmpty() {
            try (EntryIterator<K, V> it = iterator()) {
                return !it.hasNext();
            }
        }

        @Override
        public boolean contains(Object o) {
            return this.map != null && this.map.containsKey(o);
        }

    }

    static class EmptyEntrySet<K, V> extends EntrySet<K, V> {

    }

    public static class EntryIterator<K, V> implements Iterator<Entry<K, V>>, AutoCloseable {

        final EntrySet<K, V> entrySet;
        final Cursor<?> cursor;
        private boolean closed;

        EntryIterator(EntrySet<K, V> entrySet) {
            this.entrySet = entrySet;
            this.cursor = entrySet == null?
                    null: entrySet.map.openCursor();
        }

        protected EntryIterator() {
            this(null);
        }

        /**
         * Fetching a batch items.
         * @return the batch
         */
        List<Entry<K, V>> fetch() {
            if (hasNext()) {
                List<Entry<K, V>> entries = new ArrayList<>(50);
                int i = 0;
                do {
                    entries.add(next());
                } while (++i < 50 && hasNext());
                return entries;
            } else {
                return new ArrayList<>(0);
            }
        }

        @Override
        public boolean hasNext() {
            if (this.cursor == null || this.closed) {
                return false;
            }

            boolean failed = true;
            try {
                boolean has = this.cursor.next();
                if (!has) close();
                failed = false;
                return has;
            } finally {
                if (failed) close();
            }
        }

        @Override
        public Entry<K, V> next() {
            if (this.cursor == null || this.closed) {
                throw new NoSuchElementException();
            }

            boolean failed = true;
            try {
                MDBMap<K, V> map = this.entrySet.map;
                K k = map.getKeyType().read(buffer(this.cursor.key()));
                V v = map.getValueType().read(buffer(this.cursor.val()));
                Entry<K, V> item = new SimpleImmutableEntry<>(k, v);
                failed = false;
                return item;
            } finally {
                if (failed) close();
            }
        }

        @Override
        public void close() {
            if (!this.closed && this.cursor != null) {
                this.cursor.close();
                this.closed = true;
            }
        }
    }

    static class EmptyEntryIterator<K, V> extends EntryIterator<K, V> {

    }

    public static class FilterMap<K, V> extends MDBMap<K, V> {

        protected final MDBMap<K, V> base;

        public FilterMap(MDBMap<K, V> base) {
            this.base = base;
        }

        @Override
        public V put(K key, V value) {
            return this.base.put(key, value);
        }

        @Override
        public void append(K key, V value) {
            this.base.append(key, value);
        }

        @Override
        public V putIfAbsent(K key, V value) {
            return this.base.putIfAbsent(key, value);
        }

        @Override
        public DataType<K> getKeyType() {
            return this.base.getKeyType();
        }

        @Override
        public DataType<V> getValueType() {
            return this.base.getValueType();
        }

        @Override
        public MDBMap.EntrySet<K, V> entrySet() {
            return this.base.entrySet();
        }

        @Override
        public Set<K> keySet() {
            return this.base.keySet();
        }

        @Override
        public List<K> keyList() {
            return this.base.keyList();
        }

        @Override
        public K firstKey() {
            return this.base.firstKey();
        }

        @Override
        public K lastKey() {
            return this.base.lastKey();
        }

        @Override
        public Entry<K, V> firstEntry() {
            return this.base.firstEntry();
        }

        @Override
        public Entry<K, V> lastEntry() {
            return this.base.lastEntry();
        }

        @Override
        public K ceilingKey(K key) {
            return this.base.ceilingKey(key);
        }

        @Override
        public K floorKey(K key) {
            return this.base.floorKey(key);
        }

        @Override
        public K lowerKey(K key) {
            return this.base.lowerKey(key);
        }

        @Override
        public K higherKey(K key) {
            return this.base.higherKey(key);
        }

        @Override
        public K getKey(long index) {
            return this.base.getKey(index);
        }

        @Override
        public long getKeyIndex(K key) {
            return this.base.getKeyIndex(key);
        }

        @Override
        public V get(Object key) {
            return this.base.get(key);
        }

        @Override
        protected MDBCursor<K, V> doCursor(K from, K to, boolean reverse, boolean onlyKey) {
            return this.base.doCursor(from, to, reverse, onlyKey);
        }

        @Override
        public int size() {
            return this.base.size();
        }

        @Override
        public String getName() {
            return this.base.getName();
        }

        @Override
        public long sizeAsLong() {
            return this.base.sizeAsLong();
        }

        @Override
        public V remove(Object key) {
            return this.base.remove(key);
        }

        @Override
        public boolean remove(Object key, Object value) {
            return this.base.remove(key, value);
        }

        @Override
        public boolean replace(K key, V oldValue, V newValue) {
            return this.base.replace(key, oldValue, newValue);
        }

        @Override
        public V replace(K key, V value) {
            return this.base.replace(key, value);
        }

        @Override
        public boolean containsKey(Object key) {
            return this.base.containsKey(key);
        }

        @Override
        public void clear() {
            this.base.clear();
        }

        @Override
        public void setVolatile(boolean isVolatile) {
            this.base.setVolatile(isVolatile);
        }

        @Override
        public boolean isVolatile() {
            return this.base.isVolatile();
        }

        @Override
        Cursor<?> openCursor() {
            return this.base.openCursor();
        }

        @Override
        public boolean isEmpty() {
            return this.base.isEmpty();
        }

        @Override
        int getStateFlags() {
            return this.base.getStateFlags();
        }

        @Override
        void setStateFlags(int stateFlags) {
            this.base.setStateFlags(stateFlags);
        }

        @Override
        void rollbackState() {
            this.base.rollbackState();
        }

        @Override
        boolean isDeleting() {
            return this.base.isDeleting();
        }

        @Override
        void setDeleted() {
            this.base.setDeleted();
        }

        @Override
        boolean isDeleted() {
            return this.base.isDeleted();
        }

        @Override
        void setLocal(boolean local) {
            this.base.setLocal(local);
        }

        @Override
        boolean isLocal() {
            return this.base.isLocal();
        }

        @Override
        void markDirty(long newEntries) {
            this.base.markDirty(newEntries);
        }

        @Override
        void cleanDirty() {
            this.base.cleanDirty();
        }

        @Override
        void drop(boolean del) {
            this.base.drop(del);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }

            if (o instanceof FilterMap) {
                FilterMap<?, ?> m = (FilterMap<?, ?>)o;
                return this.base.equals(m.base);
            } else {
                return this.base.equals(o);
            }
        }

    }

}
