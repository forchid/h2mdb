/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.command.query.AllColumnsForPlan;
import org.h2.engine.SessionLocal;
import org.h2.index.Cursor;
import org.h2.index.IndexType;
import org.h2.mdbstore.MDBMap;
import org.h2.message.DbException;
import org.h2.result.Row;
import org.h2.result.RowFactory;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.table.Column;
import org.h2.table.IndexColumn;
import org.h2.table.TableFilter;

import java.util.List;

/**
 * An index that delegates indexing to another index.
 */
public final class MDBDelegateIndex extends MDBIndex<Long, SearchRow> {

    private final MDBPrimaryIndex mainIndex;

    public MDBDelegateIndex(MDBTable table, int id, String name, MDBPrimaryIndex mainIndex, IndexType indexType) {
        super(table, id, name, IndexColumn.wrap(new Column[] { table.getColumn(mainIndex.getMainIndexColumn()) }),
                1, indexType);
        if (id < 0) {
            throw DbException.getInternalError(name);
        }
        this.mainIndex = mainIndex;
    }

    @Override
    public RowFactory getRowFactory() {
        return this.mainIndex.getRowFactory();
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
    public MDBMap<Long, SearchRow> getStoreMap() {
        return this.mainIndex.getStoreMap();
    }

    @Override
    public void add(SessionLocal session, Row row) {
        // nothing to do
    }

    @Override
    public Row getRow(SessionLocal session, long key) {
        return this.mainIndex.getRow(session, key);
    }

    @Override
    public boolean isRowIdIndex() {
        return true;
    }

    @Override
    public boolean canGetFirstOrLast() {
        return true;
    }

    @Override
    public void close(SessionLocal session) {
        // nothing to do
    }

    @Override
    public Cursor find(SessionLocal session, SearchRow first, SearchRow last, boolean reverse) {
        return this.mainIndex.find(session, first, last, reverse);
    }

    @Override
    public Cursor findFirstOrLast(SessionLocal session, boolean first) {
        return this.mainIndex.findFirstOrLast(session, first);
    }

    @Override
    public int getColumnIndex(Column col) {
        return isFirstColumn(col) ? 0 : -1;
    }

    @Override
    public boolean isFirstColumn(Column column) {
        return column.getColumnId() == this.mainIndex.getMainIndexColumn()
                && column.getTable() == this.table;
    }

    @Override
    public double getCost(SessionLocal session, int[] masks,
            TableFilter[] filters, int filter, SortOrder sortOrder,
            AllColumnsForPlan allColumnsSet, boolean isSelectCommand) {
        return 10 * getCostRangeIndex(masks, this.mainIndex.getRowCountApproximation(session),
                filters, filter, sortOrder, true, allColumnsSet, isSelectCommand);
    }

    @Override
    public boolean needRebuild() {
        return false;
    }

    @Override
    public void remove(SessionLocal session, Row row) {
        // nothing to do
    }

    @Override
    public void update(SessionLocal session, Row oldRow, Row newRow) {
        // nothing to do
    }

    @Override
    public void remove(SessionLocal session) {
        this.mainIndex.setMainIndexColumn(SearchRow.ROWID_INDEX);
    }

    @Override
    public void truncate(SessionLocal session) {
        // nothing to do
    }

    @Override
    public long getRowCount(SessionLocal session) {
        return this.mainIndex.getRowCount(session);
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        return this.mainIndex.getRowCountApproximation(session);
    }

}
