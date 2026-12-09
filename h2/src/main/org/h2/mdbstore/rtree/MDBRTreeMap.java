/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.rtree;

import org.h2.mdbstore.MDBCursor;
import org.h2.mdbstore.MDBMap;
import org.h2.mvstore.rtree.Spatial;
import org.h2.mvstore.rtree.SpatialDataType;
import org.h2.mvstore.type.DataType;

import java.util.Iterator;
import java.util.Map;

/**
 * A simple r-tree implementation based on {@link MDBMap}.
 *
 * @param <V> the value class
 */
public class MDBRTreeMap<V> extends MDBMap<Spatial, V> {

    /**
     * The spatial key type.
     */
    private final SpatialDataType keyType;
    private final MDBMap<Spatial, V> base;

    public MDBRTreeMap(Map<String, Object> config, SpatialDataType keyType, DataType<V> valueType) {
        super(config, keyType, valueType);
        this.keyType = keyType;
        this.base = null;
    }

    public MDBRTreeMap(MDBMap<Spatial, V> base) {
        super(base);
        this.base = base;
        this.keyType = (SpatialDataType)base.getKeyType();
    }

    private MDBRTreeMap(MDBRTreeMap<V> source) {
        super(source);
        this.keyType = source.keyType;
        this.base = null;
    }

    @Override
    public MDBRTreeMap<V> cloneIt() {
        return new MDBRTreeMap<>(this);
    }

    /**
     * Iterate over all keys that have an intersection with the given rectangle.
     *
     * @param x the rectangle
     * @return the iterator
     */
    public RTreeCursor<V> findIntersectingKeys(Spatial x) {
        return new IntersectsRTreeCursor<>(cursor(null), x, this.keyType);
    }

    /**
     * Iterate over all keys that are fully contained within the given
     * rectangle.
     *
     * @param x the rectangle
     * @return the iterator
     */
    public RTreeCursor<V> findContainedKeys(Spatial x) {
        return new ContainsRTreeCursor<>(cursor(null), x, keyType);
    }

    /**
     * Add a given key-value pair. The key should not exist (if it exists, the
     * result is undefined).
     *
     * @param key the key
     * @param value the value
     */
    public void add(Spatial key, V value) {
        super.put(key, value);
    }

    @Override
    public void setVolatile(boolean isVolatile) {
        if (this.base == null) super.setVolatile(isVolatile);
        else this.base.setVolatile(isVolatile);
    }

    @Override
    public boolean isVolatile() {
        if (this.base == null) return super.isVolatile();
        else return this.base.isVolatile();
    }

    /**
     * A cursor to iterate over a subset of the keys.
     */
    public abstract static class RTreeCursor<V> implements Iterator<Spatial>, AutoCloseable {

        private final Spatial filter;
        private Spatial current;
        private final MDBCursor<Spatial, V> cursor;
        private boolean initialized;

        protected RTreeCursor(MDBCursor<Spatial, V> cursor, Spatial filter) {
            this.cursor = cursor;
            this.filter = filter;
        }

        @Override
        public boolean hasNext() {
            if (!this.initialized) {
                // init
                fetchNext();
                this.initialized = true;
            }
            if (this.current != null) {
                close();
                return true;
            } else {
                return false;
            }
        }

        /**
         * Skip over that many entries. This method is relatively fast (for this
         * map implementation) even if many entries need to be skipped.
         *
         * @param n the number of entries to skip
         */
        public void skip(long n) {
            while (hasNext() && n-- > 0) {
                fetchNext();
            }
        }

        @Override
        public Spatial next() {
            if (!hasNext()) {
                return null;
            }
            Spatial c = this.current;
            fetchNext();
            return c;
        }

        /**
         * Fetch the next entry if there is one.
         */
        void fetchNext() {
            Spatial filter = this.filter;
            if (filter == null) {
                if (this.cursor.hasNext()) {
                    this.current = this.cursor.next();
                    return;
                }
            } else {
                while (this.cursor.hasNext()) {
                    Spatial c = this.cursor.next();
                    if (check(true, c, filter)) {
                        this.current = c;
                        return;
                    }
                }
            }

            this.current = null;
        }

        @Override
        public void close() {
            this.cursor.close();
        }

        /**
         * Check a given key.
         *
         * @param leaf if the key is from a leaf page
         * @param key the stored key
         * @param test the user-supplied test key
         * @return true if there is a match
         */
        protected abstract boolean check(boolean leaf, Spatial key, Spatial test);

    }

    private static final class IntersectsRTreeCursor<V> extends RTreeCursor<V> {
        private final SpatialDataType keyType;

        IntersectsRTreeCursor(MDBCursor<Spatial, V> cursor, Spatial filter, SpatialDataType keyType) {
            super(cursor, filter);
            this.keyType = keyType;
        }

        @Override
        protected boolean check(boolean leaf, Spatial key, Spatial test) {
            return this.keyType.isOverlap(key, test);
        }
    }

    private static final class ContainsRTreeCursor<V> extends RTreeCursor<V> {
        private final SpatialDataType keyType;

        ContainsRTreeCursor(MDBCursor<Spatial, V> cursor, Spatial filter, SpatialDataType keyType) {
            super(cursor, filter);
            this.keyType = keyType;
        }

        @Override
        protected boolean check(boolean leaf, Spatial key, Spatial test) {
            return leaf ?
                keyType.isInside(key, test) :
                keyType.isOverlap(key, test);
        }
    }

    @Override
    public String getType() {
        return "rtree";
    }

    /**
     * A builder for this class.
     *
     * @param <V> the value type
     */
    public static class Builder<V> extends MDBMap.BasicBuilder<MDBRTreeMap<V>, Spatial, V> {

        private int dimensions = 2;

        /**
         * Create a new builder for maps with 2 dimensions.
         */
        public Builder() {
            setKeyType(new SpatialDataType(dimensions));
        }

        /**
         * Set the dimensions.
         *
         * @param dimensions the dimensions to use
         * @return this
         */
        public Builder<V> dimensions(int dimensions) {
            this.dimensions = dimensions;
            setKeyType(new SpatialDataType(dimensions));
            return this;
        }

        /**
         * Set the key data type.
         *
         * @param valueType the key type
         * @return this
         */
        @Override
        public Builder<V> valueType(DataType<? super V> valueType) {
            setValueType(valueType);
            return this;
        }

        @Override
        public MDBRTreeMap<V> create(Map<String, Object> config) {
            return new MDBRTreeMap<>(config, (SpatialDataType)getKeyType(), getValueType());
        }
    }

}
