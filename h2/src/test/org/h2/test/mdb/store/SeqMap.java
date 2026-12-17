/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.mdb.store;

import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

import org.h2.mdbstore.MDBMap;
import org.h2.mvstore.type.DataType;

/**
 * A custom map returning the keys and values 1 .. 10.
 */
public class SeqMap extends MDBMap.DefaultMap<Long, Long> {

    /**
     * The minimum value.
     */
    int min = 1;

    /**
     * The maximum value.
     */
    int max = 10;

    public SeqMap(Map<String, Object> config, DataType<Long> keyType, DataType<Long> valueType) {
        super(config, keyType, valueType);
    }

    @Override
    public Set<Long> keySet() {
        return new AbstractSet<>() {

            @Override
            public Iterator<Long> iterator() {
                return new Iterator<>() {

                    long x = min;

                    @Override
                    public boolean hasNext() {
                        return x <= max;
                    }

                    @Override
                    public Long next() {
                        return x++;
                    }

                };
            }

            @Override
            public int size() {
                return max - min + 1;
            }
        };
    }

    /**
     * A builder for this class.
     */
    public static class Builder extends MDBMap.Builder<Long, Long> {
        @Override
        public SeqMap create(Map<String, Object> config) {
            return new SeqMap(config, getKeyType(), getValueType());
        }

    }

}
