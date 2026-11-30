/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore;

import org.lmdbjava.CursorIterable;

import java.nio.ByteBuffer;
import java.util.Iterator;

/**
 * A cursor to iterate over elements in ascending or descending order.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class MDBCursor<K,V> implements Iterator<K>, AutoCloseable {

    private final MDBMap<K, V> map;
    private final CursorIterable<byte[]> cursor;
    private final Iterator<CursorIterable.KeyVal<byte[]>> base;

    private K lastKey;
    private V lastValue;

    public MDBCursor(MDBMap<K, V> map, CursorIterable<byte[]> cursor) {
        this.map = map;
        this.cursor = cursor;
        this.base = cursor.iterator();
    }

    @Override
    public boolean hasNext() {
        return this.base.hasNext();
    }

    @Override
    public K next() {
        CursorIterable.KeyVal<byte[]> item = this.base.next();
        ByteBuffer b = MDBMap.buffer(item.key());
        this.lastKey = this.map.getKeyType().read(b);
        b = MDBMap.buffer(item.val());
        this.lastValue = this.map.getValueType().read(b);
        return this.lastKey;
    }

    @Override
    public void remove() {
        this.base.remove();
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
        return lastValue;
    }

    @Override
    public void close() {
        this.cursor.close();
    }

}
