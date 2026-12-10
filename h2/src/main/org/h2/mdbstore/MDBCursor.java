/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore;

import org.lmdbjava.CursorIterable;

import java.nio.ByteBuffer;
import java.util.*;

/**
 * A cursor to iterate over elements in ascending or descending order.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class MDBCursor<K, V> implements MDBKeyCursor<K> {

    private final MDBMap<K, V> map;
    private final CursorIterable<?> cursor;
    private final Iterator<?> iterator;
    protected final boolean onlyKey;

    private K lastKey;
    private V lastValue;

    MDBCursor(boolean onlyKey) {
        this(null, null, onlyKey);
    }

    MDBCursor(MDBMap<K, V> map, CursorIterable<?> cursor) {
        this(map, cursor, false);
    }

    MDBCursor(MDBMap<K, V> map, CursorIterable<?> cursor, boolean onlyKey) {
        this.map = map;
        this.cursor = cursor;
        this.iterator = cursor == null? null: cursor.iterator();
        this.onlyKey = onlyKey;
    }

    /**
     * Fetching a batch items.
     * @return the batch
     */
    List<Map.Entry<K, V>> fetch() {
        if (hasNext()) {
            List<Map.Entry<K, V>> entries = new ArrayList<>(50);
            int i = 0;
            do {
                K k = next();
                V v = null;
                if (!onlyKey) v = getValue();
                entries.add(new AbstractMap.SimpleImmutableEntry<>(k, v));
            } while (++i < 50 && hasNext());
            return entries;
        } else {
            return new ArrayList<>(0);
        }
    }

    @Override
    public boolean hasNext() {
        if (this.map == null) {
            return false;
        }

        boolean failed = true;
        try {
            boolean h = this.iterator.hasNext();
            failed = false;
            return h;
        } finally {
            if (failed) close();
        }
    }

    @Override
    public K next() {
        if (this.map == null) {
            throw new NoSuchElementException();
        }

        boolean failed = true;
        try {
            CursorIterable.KeyVal<?> item;
            item = (CursorIterable.KeyVal<?>) this.iterator.next();
            ByteBuffer buf = MDBMap.buffer(item.key());
            this.lastKey = this.map.getKeyType().read(buf);
            if (!this.onlyKey) {
                buf = MDBMap.buffer(item.val());
                this.lastValue = this.map.getValueType().read(buf);
            }
            failed = false;
            return this.lastKey;
        } finally {
            if (failed) close();
        }
    }

    /**
     * Get the last read key if there was one.
     *
     * @return the key or null
     */
    public K getKey() {
        return lastKey;
    }

    /**
     * Get the last read value if there was one.
     *
     * @return the value or null
     */
    public V getValue() {
        if (this.onlyKey) {
            throw new UnsupportedOperationException("onlyKey");
        }
        return lastValue;
    }

    @Override
    public void close() {
        if (this.cursor != null) {
            this.cursor.close();
        }
    }

}
