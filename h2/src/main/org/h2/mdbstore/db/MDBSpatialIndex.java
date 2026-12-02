/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.command.query.AllColumnsForPlan;
import org.h2.engine.Database;
import org.h2.engine.SessionLocal;
import org.h2.index.Cursor;
import org.h2.index.IndexType;
import org.h2.index.SpatialIndex;
import org.h2.mdbstore.MDBMap;
import org.h2.mvstore.rtree.Spatial;
import org.h2.result.Row;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.table.IndexColumn;
import org.h2.table.TableFilter;
import org.h2.value.Value;

import java.util.List;

/**
 * This is an index based on a MDBRTreeMap.
 */
public final class MDBSpatialIndex extends MDBIndex<Spatial, Value> implements SpatialIndex {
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
        throw new UnsupportedOperationException();
    }

    @Override
    public MDBMap<Spatial, Value> getStoreMap() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void addRowsToBuffer(List<Row> rows, String bufferName) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void addBufferedRows(List<String> bufferNames) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void close(SessionLocal session) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void add(SessionLocal session, Row row) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void remove(SessionLocal session, Row row) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Cursor find(SessionLocal session, SearchRow first, SearchRow last, boolean reverse) {
        throw new UnsupportedOperationException();
    }

    @Override
    public double getCost(SessionLocal session, int[] masks, TableFilter[] filters, int filter,
                          SortOrder sortOrder, AllColumnsForPlan allColumnsSet, boolean isSelectCommand) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void remove(SessionLocal session) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void truncate(SessionLocal session) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean needRebuild() {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getRowCount(SessionLocal session) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Cursor findByGeometry(SessionLocal session, SearchRow first, SearchRow last,
                                 boolean reverse, SearchRow intersection) {
        throw new UnsupportedOperationException();
    }

}
