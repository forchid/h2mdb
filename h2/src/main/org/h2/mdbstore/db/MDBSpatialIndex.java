/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.api.ErrorCode;
import org.h2.command.query.AllColumnsForPlan;
import org.h2.engine.Database;
import org.h2.engine.SessionLocal;
import org.h2.index.Cursor;
import org.h2.index.IndexCondition;
import org.h2.index.IndexType;
import org.h2.index.SpatialIndex;
import org.h2.mdbstore.MDBKeyCursor;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.rtree.MDBRTreeMap;
import org.h2.mdbstore.rtree.MDBRTreeMap.RTreeCursor;
import org.h2.mdbstore.tx.MDBTx;
import org.h2.message.DbException;
import org.h2.mvstore.db.NullValueDataType;
import org.h2.mvstore.db.SpatialKey;
import org.h2.mvstore.rtree.Spatial;
import org.h2.result.Row;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.table.Column;
import org.h2.table.IndexColumn;
import org.h2.table.TableFilter;
import org.h2.util.IOUtils;
import org.h2.value.Value;
import org.h2.value.ValueNull;
import org.lmdbjava.LmdbException;

import java.util.Iterator;
import java.util.List;

import static org.h2.util.geometry.GeometryUtils.*;

/**
 * This is an index based on a MDBRTreeMap.
 */
public final class MDBSpatialIndex extends MDBIndex<Spatial, Value> implements SpatialIndex {

    /**
     * The multi-value table.
     */
    final MDBTable mdbTable;
    private final MDBRTreeMap<Value> spatialMap;

    /**
     * Constructor.
     *
     * @param db the database
     * @param table the table instance
     * @param id the index id
     * @param indexName the index name
     * @param columns the indexed columns (only one geometry column allowed)
     * @param uniqueColumnCount count of unique columns (0 or 1)
     * @param indexType the index type (only spatial index)
     */
    public MDBSpatialIndex(Database db, MDBTable table, int id, String indexName, IndexColumn[] columns,
                           int uniqueColumnCount, IndexType indexType) {
        super(table, id, indexName, columns, uniqueColumnCount, indexType);
        if (columns.length != 1) {
            throw DbException.getUnsupportedException("Can only index one column");
        }
        IndexColumn col = columns[0];
        if ((col.sortType & SortOrder.DESCENDING) != 0) {
            throw DbException.getUnsupportedException("Cannot index in descending order");
        }
        if ((col.sortType & SortOrder.NULLS_FIRST) != 0) {
            throw DbException.getUnsupportedException("Nulls first is not supported");
        }
        if ((col.sortType & SortOrder.NULLS_LAST) != 0) {
            throw DbException.getUnsupportedException("Nulls last is not supported");
        }
        if (col.column.getType().getValueType() != Value.GEOMETRY) {
            throw DbException.getUnsupportedException(
                    "Spatial index on non-geometry column, " + col.column.getCreateSQL());
        }
        this.mdbTable = table;
        if (!super.database.isStarting()) {
            checkIndexColumnTypes(columns);
        }
        String mapName = "index." + getId();
        MDBRTreeMap.Builder<Value> mapBuilder = new MDBRTreeMap.Builder<Value>()
                .valueType(NullValueDataType.INSTANCE);
        boolean failed = true;
        MDBTx t = this.mdbTable.getTransactionBegin();
        try {
            MDBStoreEngine storeEngine = (MDBStoreEngine) db.getStore();
            this.spatialMap = storeEngine.getMdbStore().openMap(mapName, mapBuilder);
            this.spatialMap.setVolatile(!table.isPersistData() || !indexType.isPersistent());
            t.commit();
            failed = false;
        } finally {
            if (failed) t.rollback();
        }
    }

    @Override
    public MDBMap<Spatial, Value> getStoreMap() {
        return this.spatialMap;
    }

    @Override
    public void addRowsToBuffer(List<Row> rows, String bufferName) {
        throw DbException.getInternalError();
    }

    @Override
    public void addBufferedRows(List<String> bufferNames) {
        throw DbException.getInternalError();
    }

    @Override
    public void close(SessionLocal session) {
        // ok
    }

    @Override
    public void add(SessionLocal session, Row row) {
        MDBMap<Spatial, Value> map = getMap(session);
        SpatialKey key = getKey(row);

        if (key.isNull()) {
            return;
        }

        if (super.uniqueColumnColumn > 0) {
            try (RTreeCursor<Value> cursor = this.spatialMap.findContainedKeys(key)) {
                Iterator<Spatial> it = new SpatialKeyIterator(map, cursor);
                while (it.hasNext()) {
                    Spatial k = it.next();
                    if (k.equalsIgnoringId(key)) {
                        throw getDuplicateKeyException(key.toString());
                    }
                }
            }
        }
        try {
            map.put(key, ValueNull.INSTANCE);
        } catch (LmdbException e) {
            throw this.mdbTable.convertException(e);
        }
    }

    @Override
    public void remove(SessionLocal session, Row row) {
        SpatialKey key = getKey(row);
        if (key.isNull()) {
            return;
        }

        MDBMap<Spatial, Value> map = getMap(session);
        try {
            Value old = map.remove(key);
            if (old == null) {
                StringBuilder builder = new StringBuilder();
                getSQL(builder, TRACE_SQL_FLAGS).append(": ").append(row.getKey());
                throw DbException.get(ErrorCode.ROW_NOT_FOUND_WHEN_DELETING_1, builder.toString());
            }
        } catch (LmdbException e) {
            throw this.mdbTable.convertException(e);
        }
    }

    @Override
    public Cursor find(SessionLocal session, SearchRow first, SearchRow last, boolean reverse) {
        MDBKeyCursor<Spatial> cursor = reverse ?
                this.spatialMap.keyIteratorReverse(null) :
                this.spatialMap.keyIterator(null);
        boolean failed = true;
        try {
            MDBMap<Spatial, Value> map = getMap(session);
            SpatialKeyIterator it = new SpatialKeyIterator(map, cursor);
            Cursor c = new SpatialIndexCursor(session, it, this.mdbTable);
            failed = false;
            return c;
        } finally {
            if (failed) cursor.close();
        }
    }

    @Override
    public Cursor findByGeometry(SessionLocal session, SearchRow first, SearchRow last,
                                 boolean reverse, SearchRow intersection) {
        if (intersection == null) {
            return find(session, first, last, reverse);
        }

        MDBMap<Spatial, Value> map = getMap(session);
        Iterator<Spatial> cursor = this.spatialMap.findIntersectingKeys(getKey(intersection));
        boolean failed = true;
        try {
            Iterator<Spatial> it = new SpatialKeyIterator(map, cursor);
            Cursor c = new SpatialIndexCursor(session, it, this.mdbTable);
            failed = false;
            return c;
        } finally {
            if (failed) IOUtils.closeSilently(cursor);
        }
    }

    @Override
    public double getCost(SessionLocal session, int[] masks, TableFilter[] filters, int filter,
                          SortOrder sortOrder, AllColumnsForPlan allColumnsSet, boolean isSelectCommand) {
        // Never use spatial tree index without spatial filter
        if (columns.length == 0) {
            return Long.MAX_VALUE;
        }
        for (Column column : columns) {
            int index = column.getColumnId();
            int mask = masks[index];
            if ((mask & IndexCondition.SPATIAL_INTERSECTS) != IndexCondition.SPATIAL_INTERSECTS) {
                return Long.MAX_VALUE;
            }
        }
        return 10 * getCostRangeIndex(masks, this.spatialMap.sizeAsLongMax(), filters, filter,
                sortOrder, true, allColumnsSet, isSelectCommand);
    }

    @Override
    public void remove(SessionLocal session) {
        MDBMap<Spatial, Value> map = getMap(session);
        MDBTx t = (MDBTx) session.getTransaction();
        t.removeMap(map);
    }

    @Override
    public void truncate(SessionLocal session) {
        MDBMap<Spatial, Value> map = getMap(session);
        map.clear();
    }

    @Override
    public boolean needRebuild() {
        try {
            return this.spatialMap.sizeAsLongMax() == 0;
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    @Override
    public long getRowCount(SessionLocal session) {
        MDBMap<Spatial, Value> map = getMap(session);
        return map.sizeAsLong();
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        try {
            MDBMap<Spatial, Value> map = getMap(session);
            return map.sizeAsLongMax();
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    private SpatialKey getKey(SearchRow row) {
        Value v = row.getValue(this.columnIds[0]);
        double[] env;
        if (v == ValueNull.INSTANCE ||
                (env = v.convertToGeometry(null).getEnvelopeNoCopy()) == null) {
            return new SpatialKey(row.getKey());
        }
        return new SpatialKey(row.getKey(),
                (float) env[MIN_X], (float) env[MAX_X],
                (float) env[MIN_Y], (float) env[MAX_Y]);
    }

    private static class SpatialKeyIterator implements Iterator<Spatial>, AutoCloseable {

        private final MDBMap<Spatial, Value> map;
        private final Iterator<Spatial> iterator;
        private Spatial current;

        SpatialKeyIterator(MDBMap<Spatial, Value> map, Iterator<Spatial> iterator) {
            this.map = map;
            this.iterator = iterator;
            fetchNext();
        }

        private void fetchNext() {
            while (iterator.hasNext()) {
                current = iterator.next();
                if (map.containsKey(current)) {
                    return;
                }
            }
            current = null;
        }

        @Override
        public boolean hasNext() {
            return current != null;
        }

        @Override
        public Spatial next() {
            Spatial result = current;
            fetchNext();
            return result;
        }

        @Override
        public void close() {
            IOUtils.closeSilently(this.iterator);
        }
    }

    /**
     * A cursor.
     */
    private static class SpatialIndexCursor implements Cursor, AutoCloseable {

        private final SessionLocal session;
        private final Iterator<Spatial> it;
        private final MDBTable mdbTable;
        private Spatial current;
        private SearchRow searchRow;
        private Row row;

        SpatialIndexCursor(SessionLocal session, Iterator<Spatial> it, MDBTable mdbTable) {
            this.session = session;
            this.it = it;
            this.mdbTable = mdbTable;
        }

        @Override
        public Row get() {
            if (row == null) {
                SearchRow r = getSearchRow();
                if (r != null) {
                    row = mdbTable.getRow(session, r.getKey());
                }
            }
            return row;
        }

        @Override
        public SearchRow getSearchRow() {
            if (searchRow == null) {
                if (current != null) {
                    searchRow = mdbTable.getTemplateRow();
                    searchRow.setKey(current.getId());
                }
            }
            return searchRow;
        }

        @Override
        public boolean next() {
            current = it.hasNext() ? it.next() : null;
            searchRow = null;
            row = null;
            if (current != null) {
                return true;
            } else {
                close();
                return false;
            }
        }

        @Override
        public boolean previous() {
            throw DbException.getUnsupportedException("previous");
        }

        @Override
        public void close() {
            IOUtils.closeSilently(this.it);
        }
    }

}
