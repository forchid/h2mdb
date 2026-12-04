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
import org.h2.index.IndexType;
import org.h2.index.SingleRowCursor;
import org.h2.mdbstore.MDBCursor;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.tx.MDBTx;
import org.h2.mdbstore.tx.MDBTxEngine;
import org.h2.message.DbException;
import org.h2.mvstore.db.RowDataType;
import org.h2.mvstore.type.LongDataType;
import org.h2.result.Row;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.storage.tx.Tx;
import org.h2.table.Column;
import org.h2.table.IndexColumn;
import org.h2.table.TableFilter;
import org.h2.value.Value;
import org.h2.value.ValueDecfloat;
import org.h2.value.ValueLob;
import org.lmdbjava.LmdbException;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A indexed table stored in a MDBStore.
 */
public class MDBPrimaryIndex extends MDBIndex<Long, SearchRow> {

    private final MDBTable mdbTable;
    private final String mapName;
    private final MDBMap<Long, SearchRow> dataMap;

    private final AtomicLong lastKey = new AtomicLong();
    private int mainIndexColumn = SearchRow.ROWID_INDEX;

    public MDBPrimaryIndex(Database db, MDBTable table, int id, IndexColumn[] columns, IndexType indexType) {
        super(table, id, table.getName() + "_DATA", columns, 0, indexType);
        this.mdbTable = table;
        RowDataType valueType = table.getRowFactory().getRowDataType();
        this.mapName = "table." + getId();

        Tx tx = table.getTransactionBegin();
        boolean failed = true;
        try {
            MDBTxEngine txEngine = table.getTransactionStore();
            this.dataMap = txEngine.openMap(this.mapName, LongDataType.INSTANCE, valueType);
            if (!db.isStarting()) {
                this.dataMap.clear();
            }
            this.dataMap.setVolatile(!table.isPersistData() || !indexType.isPersistent());
            Long k = this.dataMap.lastKey();
            this.lastKey.set(k == null ? 0 : k);
            tx.commit();
            failed = false;
        } finally {
            if (failed) tx.rollback();
        }
    }

    @Override
    public MDBTable getTable() {
        return this.mdbTable;
    }

    @Override
    public String getCreateSQL() {
        return null;
    }

    @Override
    public String getPlanSQL() {
        return this.table.getSQL(new StringBuilder(), TRACE_SQL_FLAGS)
                .append(".tableScan").toString();
    }

    public String getMapName() {
        return this.mapName;
    }

    @Override
    public MDBMap<Long, SearchRow> getStoreMap() {
        return this.dataMap;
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
    public boolean isRowIdIndex() {
        return true;
    }

    @Override
    public boolean areRowsEquivalent(Row rowOne, Row rowTwo) {
        return rowOne == rowTwo || rowOne.getKey() == rowTwo.getKey();
    }

    @Override
    public void close(SessionLocal session) {
        // ok
    }

    @Override
    public void add(SessionLocal session, Row row) {
        if (this.mainIndexColumn == SearchRow.ROWID_INDEX) {
            if (row.getKey() == 0) {
                row.setKey(this.lastKey.incrementAndGet());
            }
        } else {
            long c = row.getValue(this.mainIndexColumn).getLong();
            row.setKey(c);
        }

        MDBMap<Long, SearchRow> map = getMap(session);
        if (this.mdbTable.getContainsLargeObject()) {
            for (int i = 0, len = row.getColumnCount(); i < len; i++) {
                Value v = row.getValue(i);
                if (v instanceof ValueLob) {
                    ValueLob lob = ((ValueLob) v).copy(super.database, getId());
                    session.removeAtCommitStop(lob);
                    if (v != lob) {
                        row.setValue(i, lob);
                    }
                }
            }
        }

        long rowKey = row.getKey();
        try {
            Row old = (Row) map.putIfAbsent(rowKey, row);
            if (old != null) {
                String message = getDuplicatePrimaryKeyMessage(this.mainIndexColumn)
                        .append(' ').append(old).toString();
                DbException e = DbException.get(ErrorCode.DUPLICATE_KEY_1, message);
                e.setSource(this);
                throw e;
            }
        } catch (LmdbException e) {
            throw this.mdbTable.convertException(e);
        }
        // because it's possible to directly update the key using the _rowid_
        // syntax
        long last;
        while (rowKey > (last = this.lastKey.get())) {
            if(this.lastKey.compareAndSet(last, rowKey)) break;
        }
    }

    @Override
    public void remove(SessionLocal session, Row row) {
        MDBMap<Long, SearchRow> map = getMap(session);

        if (this.mdbTable.getContainsLargeObject()) {
            for (int i = 0, len = row.getColumnCount(); i < len; i++) {
                Value v = row.getValue(i);
                if (v instanceof ValueLob) {
                    session.removeAtCommit((ValueLob) v);
                }
            }
        }

        try {
            Row existing = (Row)map.remove(row.getKey());
            if (existing == null) {
                StringBuilder builder = new StringBuilder();
                getSQL(builder, TRACE_SQL_FLAGS).append(": ").append(row.getKey());
                throw DbException.get(ErrorCode.ROW_NOT_FOUND_WHEN_DELETING_1, builder.toString());
            }
        } catch (LmdbException e) {
            throw this.mdbTable.convertException(e);
        }
    }

    @Override
    public void update(SessionLocal session, Row oldRow, Row newRow) {
        long key = oldRow.getKey();
        assert this.mainIndexColumn != SearchRow.ROWID_INDEX || key != 0;
        assert key == newRow.getKey() : key + " != " + newRow.getKey();

        MDBMap<Long, SearchRow> map = getMap(session);
        if (this.mdbTable.getContainsLargeObject()) {
            for (int i = 0, len = oldRow.getColumnCount(); i < len; i++) {
                Value oldValue = oldRow.getValue(i);
                Value newValue = newRow.getValue(i);
                if (oldValue != newValue) {
                    if (oldValue instanceof ValueLob) {
                        session.removeAtCommit((ValueLob) oldValue);
                    }
                    if (newValue instanceof ValueLob) {
                        ValueLob lob = ((ValueLob) newValue).copy(super.database, getId());
                        session.removeAtCommitStop(lob);
                        if (newValue != lob) {
                            newRow.setValue(i, lob);
                        }
                    }
                }
            }
        }

        try {
            Object existing = map.put(key, newRow);
            if (existing == null) {
                StringBuilder builder = new StringBuilder();
                getSQL(builder, TRACE_SQL_FLAGS).append(": ").append(key);
                throw DbException.get(ErrorCode.ROW_NOT_FOUND_IN_PRIMARY_INDEX, builder.toString());
            }
        } catch (LmdbException e) {
            throw this.mdbTable.convertException(e);
        }

        // Because it's possible to directly update the key using the `_rowid_` syntax
        if (newRow.getKey() > this.lastKey.get()) {
            this.lastKey.set(newRow.getKey());
        }
    }

    @Override
    public Cursor find(SessionLocal session, SearchRow first, SearchRow last, boolean reverse) {
        Long min, max;
        Value v;
        if (first == null) {
            min = null;
        } else if (this.mainIndexColumn == SearchRow.ROWID_INDEX
                || (v = first.getValue(this.mainIndexColumn)) == null) {
            min = first.getKey();
        } else {
            switch (v.getValueType()) {
            case Value.NULL:
                return SingleRowCursor.EMPTY;
            case Value.REAL:
            case Value.DOUBLE: {
                double d = v.getDouble();
                if (Double.isNaN(d)) {
                    return SingleRowCursor.EMPTY;
                } else {
                    min = (long) d;
                }
                break;
            }
            case Value.DECFLOAT:
                if (!((ValueDecfloat) v).isFinite()) {
                    if (v == ValueDecfloat.NEGATIVE_INFINITY) {
                        min = null;
                    } else {
                        return SingleRowCursor.EMPTY;
                    }
                    break;
                }
                //$FALL-THROUGH$
            case Value.NUMERIC: {
                BigDecimal bd = v.getBigDecimal();
                if (bd.compareTo(Value.MAX_LONG_DECIMAL) > 0) {
                    return SingleRowCursor.EMPTY;
                } else if (bd.compareTo(Value.MIN_LONG_DECIMAL) < 0) {
                    min = null;
                } else {
                    min = bd.longValue();
                }
                break;
            }
            default:
                min = v.getLong();
            }
        }
        if (last == null) {
            max = null;
        } else if (this.mainIndexColumn == SearchRow.ROWID_INDEX
                || (v = last.getValue(this.mainIndexColumn)) == null) {
            max = last.getKey();
        } else {
            switch (v.getValueType()) {
            case Value.NULL:
                return SingleRowCursor.EMPTY;
            case Value.REAL:
            case Value.DOUBLE: {
                double d = v.getDouble();
                if (Double.isNaN(d)) {
                    max = null;
                } else {
                    max = (long) d;
                }
                break;
            }
            case Value.DECFLOAT:
                if (!((ValueDecfloat) v).isFinite()) {
                    if (v == ValueDecfloat.NEGATIVE_INFINITY) {
                        return SingleRowCursor.EMPTY;
                    } else {
                        max = null;
                    }
                    break;
                }
                //$FALL-THROUGH$
            case Value.NUMERIC: {
                BigDecimal bd = v.getBigDecimal();
                if (bd.compareTo(Value.MAX_LONG_DECIMAL) > 0) {
                    max = null;
                } else if (bd.compareTo(Value.MIN_LONG_DECIMAL) < 0) {
                    return SingleRowCursor.EMPTY;
                } else {
                    max = bd.longValue();
                }
                break;
            }
            default:
                max = v.getLong();
            }
        }

        MDBMap<Long, SearchRow> map = getMap(session);
        // Note that LMDB supports the isolation level `SNAPSHOT` or `SERIALIZABLE`.
        if (min != null && max != null && min.longValue() == max.longValue()) {
            return new SingleRowCursor(setRowKey((Row) map.get(min), min));
        }
        return new PrimaryIndexCursor<>(map.cursor(min, max, reverse));
    }

    private static Row setRowKey(Row row, long key) {
        if (row != null && row.getKey() == 0) {
            row.setKey(key);
        }
        return row;
    }

    @Override
    public Row getRow(SessionLocal session, long key) {
        Row row = (Row) getMap(session).get(key);
        if (row == null) {
            throw DbException.get(ErrorCode.ROW_NOT_FOUND_IN_PRIMARY_INDEX,
                                    getTraceSQL(), String.valueOf(key));
        }
        return setRowKey(row, key);
    }

    @Override
    public boolean canGetFirstOrLast() {
        return true;
    }

    @Override
    public Cursor findFirstOrLast(SessionLocal session, boolean first) {
        MDBMap<Long, SearchRow> map = getMap(session);
        // Note that LMDB supports the isolation level `SNAPSHOT` or `SERIALIZABLE`.
        Map.Entry<Long, SearchRow> entry = first ? map.firstEntry() : map.lastEntry();
        return entry != null ? new SingleRowCursor(setRowKey((Row) entry.getValue(), entry.getKey()))
                : SingleRowCursor.EMPTY;
    }

    @Override
    public double getCost(SessionLocal session, int[] masks,
            TableFilter[] filters, int filter, SortOrder sortOrder,
            AllColumnsForPlan allColumnsSet, boolean isSelectCommand) {
        try {
            MDBMap<Long, SearchRow> map = getMap(session);
            return 10 * getCostRangeIndex(masks, map.sizeAsLongMax()/* to optimize! */,
                    filters, filter, sortOrder, true, allColumnsSet, isSelectCommand);
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    @Override
    public int getColumnIndex(Column col) {
        // can not use this index - use the delegate index instead
        return -1;
    }

    @Override
    public boolean isFirstColumn(Column column) {
        int columnId = column.getColumnId();
        return columnId == SearchRow.ROWID_INDEX && column.getTable() == this.table;
    }

    @Override
    public void remove(SessionLocal session) {
        MDBTx tx = (MDBTx) session.getTransaction();
        tx.removeMap(this.dataMap);
    }

    @Override
    public void truncate(SessionLocal session) {
        MDBMap<Long, SearchRow> map = getMap(session);
        if (this.mdbTable.getContainsLargeObject()) {
            super.database.getLobStorage().removeAllForTable(this.table.getId());
        }
        map.clear();
    }

    @Override
    public boolean needRebuild() {
        return false;
    }

    @Override
    public long getRowCount(SessionLocal session) {
        return getMap(session).sizeAsLong();
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        return getRowCountMax();
    }

    public void setMainIndexColumn(int mainIndexColumn) {
        this.mainIndexColumn = mainIndexColumn;
    }

    public int getMainIndexColumn() {
        return mainIndexColumn;
    }

    /**
     * The maximum number of rows, including uncommitted rows of any session.
     *
     * @return the maximum number of rows
     */
    public long getRowCountMax() {
        return this.dataMap.sizeAsLongMax();
    }

    static class PrimaryIndexCursor<V> implements Cursor, AutoCloseable {

        private final MDBCursor<Long, V> cursor;

        PrimaryIndexCursor(MDBCursor<Long, V> cursor) {
            this.cursor = cursor;
        }

        @Override
        public Row get() {
            Row row = (Row) this.cursor.getValue();
            if (row != null && row.getKey() == 0) {
                row.setKey(this.cursor.getKey());
            }
            return row;
        }

        @Override
        public SearchRow getSearchRow() {
            return get();
        }

        @Override
        public boolean next() {
            boolean h = this.cursor.hasNext();
            if (h) this.cursor.next();
            return h;
        }

        @Override
        public boolean previous() {
            throw DbException.getUnsupportedException("previous");
        }

        @Override
        public void close() {
            this.cursor.close();
        }

    }

}
