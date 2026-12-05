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
import org.h2.mdbstore.MDBKeyCursor;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.MDBStore;
import org.h2.mdbstore.tx.MDBTx;
import org.h2.message.DbException;
import org.h2.mvstore.db.NullValueDataType;
import org.h2.mvstore.db.RowDataType;
import org.h2.mvstore.type.DataType;
import org.h2.result.Row;
import org.h2.result.RowFactory;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.table.IndexColumn;
import org.h2.table.TableFilter;
import org.h2.value.Value;
import org.h2.value.ValueNull;
import org.lmdbjava.LmdbException;

import java.util.List;
import java.util.PriorityQueue;
import java.util.Queue;

/**
 * An second index stored in a MDBStore.
 */
public final class MDBSecondaryIndex extends MDBIndex<SearchRow, Value> {

    /**
     * The multi-value table.
     */
    private final MDBTable mdbTable;
    private final MDBMap<SearchRow, Value> dataMap;

    public MDBSecondaryIndex(Database db, MDBTable table, int id, String indexName,
                             IndexColumn[] columns, int uniqueColumnCount, IndexType indexType) {
        super(table, id, indexName, columns, uniqueColumnCount, indexType);
        this.mdbTable = table;
        if (!super.database.isStarting()) {
            checkIndexColumnTypes(columns);
        }
        String mapName = "index." + getId();
        RowDataType keyType = getRowFactory().getRowDataType();
        MDBTx t = this.mdbTable.getTransactionBegin();
        boolean failed = true;
        try {
            this.dataMap = t.openMap(mapName, keyType, NullValueDataType.INSTANCE);
            if (!keyType.equals(this.dataMap.getKeyType())) {
                throw DbException.getInternalError(
                        "Incompatible key type, expected " + keyType + " but got "
                                + this.dataMap.getKeyType() + " for index " + indexName);
            }
            this.dataMap.setVolatile(!table.isPersistData() || !indexType.isPersistent());
            if (!db.isStarting()) {
                this.dataMap.clear();
            }
            t.commit();
            failed = false;
        } finally {
            if (failed) t.rollback();
        }
    }

    @Override
    public MDBMap<SearchRow, Value> getStoreMap() {
        return this.dataMap;
    }

    @Override
    public void addRowsToBuffer(List<Row> rows, String bufferName) {
        MDBMap<SearchRow, Value> map = openMap(bufferName);
        for (Row row : rows) {
            SearchRow r = getRowFactory().createRow();
            r.copyFrom(row);
            map.append(r, ValueNull.INSTANCE);
        }
    }

    @Override
    public void addBufferedRows(List<String> bufferNames) {
        int buffersCount = bufferNames.size();
        Queue<Source> queue = new PriorityQueue<>(buffersCount,
                new Source.Comparator(getRowFactory().getRowDataType()));
        try {
            for (String bufferName : bufferNames) {
                MDBMap<SearchRow, Value> map = openMap(bufferName);
                MDBKeyCursor<SearchRow> iter = map.keyIterator();
                if (iter.hasNext()) {
                    queue.offer(new Source(iter));
                }
            }

            while (!queue.isEmpty()) {
                Source s = queue.poll();
                SearchRow row = s.next();

                if (needsUniqueCheck(row)) {
                    checkUnique(this.dataMap, row, Long.MIN_VALUE);
                }
                this.dataMap.put(row, ValueNull.INSTANCE);

                if (s.hasNext()) {
                    queue.offer(s);
                }
            }
        } finally {
            try {
                while (!queue.isEmpty()) {
                    queue.poll().close();
                }
            } finally {
                MDBStore mdbStore = getMdbStore();
                for (String tempMapName : bufferNames) {
                    mdbStore.removeMap(tempMapName);
                }
            }
        }
    }

    private void checkUnique(MDBMap<SearchRow, Value> dataMap, SearchRow row, long newKey) {
        RowFactory uniqueRowFactory = getUniqueRowFactory();
        SearchRow from = uniqueRowFactory.createRow();
        from.copyFrom(row);
        from.setKey(Long.MIN_VALUE);
        SearchRow to = uniqueRowFactory.createRow();
        to.copyFrom(row);
        to.setKey(Long.MAX_VALUE);

        try (MDBKeyCursor<SearchRow> it = dataMap.keyIterator(from, to)) {
            while (it.hasNext()) {
                SearchRow k = it.next();
                if (newKey != k.getKey()) {
                    if (dataMap.get(k) != null) {
                        // committed
                        throw getDuplicateKeyException(k.toString());
                    }
                    throw DbException.get(ErrorCode.CONCURRENT_UPDATE_1, this.table.getName());
                }
            }
        }
    }

    private MDBStore getMdbStore() {
        return ((MDBStoreEngine)super.database.getStore()).getMdbStore();
    }

    @Override
    public MDBTable getTable() {
        return this.mdbTable;
    }

    @Override
    public void close(SessionLocal session) {
        // ok
    }

    @Override
    public void add(SessionLocal session, Row row) {
        MDBMap<SearchRow,Value> map = getMap(session);
        SearchRow key = convertToKey(row, null);
        boolean checkRequired = needsUniqueCheck(row);
        if (checkRequired) {
            checkUnique(map, row, Long.MIN_VALUE);
        }

        try {
            map.put(key, ValueNull.INSTANCE);
        } catch (LmdbException e) {
            throw this.mdbTable.convertException(e);
        }

        if (checkRequired) {
            checkUnique(map, row, row.getKey());
        }
    }

    private SearchRow convertToKey(SearchRow r, Boolean minMax) {
        if (r == null) {
            return null;
        }

        SearchRow row = getRowFactory().createRow();
        row.copyFrom(r);
        if (minMax != null) {
            row.setKey(minMax ? Long.MAX_VALUE : Long.MIN_VALUE);
        }
        return row;
    }

    @Override
    public void remove(SessionLocal session, Row row) {
        SearchRow searchRow = convertToKey(row, null);
        try {
            MDBMap<SearchRow,Value> map = getMap(session);
            if (map.remove(searchRow) == null) {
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
        if (!areRowsEquivalent(oldRow, newRow)) {
            super.update(session, oldRow, newRow);
        }
    }

    @Override
    public Cursor find(SessionLocal session, SearchRow first, SearchRow last, boolean reverse) {
        return find(session, first, false, last, reverse);
    }

    private Cursor find(SessionLocal session, SearchRow first, boolean bigger,
                        SearchRow last, boolean reverse) {
        SearchRow min = convertToKey(first, bigger ^ reverse);
        SearchRow max = convertToKey(last, !reverse);
        MDBKeyCursor<SearchRow> cursor = getMap(session).keyIterator(min, max, reverse);
        return new SecondIndexCursor(session, cursor, this.mdbTable);
    }

    @Override
    public Cursor findFirstOrLast(SessionLocal session, boolean first) {
        MDBMap<SearchRow,Value> map = getMap(session);
        SearchRow key = first? map.firstKey(): map.lastKey();
        if (key.getValue(columnIds[0]) != ValueNull.INSTANCE) {
            return new SingleRowCursor(this.mdbTable.getRow(session, key.getKey()));
        }
        return SingleRowCursor.EMPTY;
    }

    @Override
    public Cursor findNext(SessionLocal session, SearchRow higherThan, SearchRow last) {
        return find(session, higherThan, true, last, false);
    }

    @Override
    public boolean canFindNext() {
        return true;
    }

    @Override
    public double getCost(SessionLocal session, int[] masks, TableFilter[] filters, int filter,
                          SortOrder sortOrder, AllColumnsForPlan allColumnsSet, boolean isSelectCommand) {
        try {
            MDBMap<SearchRow,Value> map = getMap(session);
            return 10 * getCostRangeIndex(masks, map.sizeAsLongMax(),
                    filters, filter, sortOrder, false, allColumnsSet, isSelectCommand);
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    @Override
    public void remove(SessionLocal session) {
        MDBTx t = (MDBTx) session.getTransaction();
        t.removeMap(getMap(session));
    }

    @Override
    public void truncate(SessionLocal session) {
        MDBMap<SearchRow,Value> map = getMap(session);
        map.clear();
    }

    @Override
    public boolean canGetFirstOrLast() {
        return true;
    }

    @Override
    public boolean needRebuild() {
        try {
            return this.dataMap.sizeAsLongMax() == 0;
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    @Override
    public long getRowCount(SessionLocal session) {
        return getMap(session).sizeAsLong();
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        try {
            MDBMap<SearchRow,Value> map = getMap(session);
            return map.sizeAsLongMax();
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    private MDBMap<SearchRow,Value> openMap(String mapName) {
        RowDataType keyType = getRowFactory().getRowDataType();
        MDBMap.Builder<SearchRow,Value> builder = new MDBMap.Builder<SearchRow,Value>()
                                                .singleWriter()
                                                .keyType(keyType)
                                                .valueType(NullValueDataType.INSTANCE);
        MDBMap<SearchRow, Value> map = getMdbStore().openMap(mapName, builder);
        if (!keyType.equals(map.getKeyType())) {
            throw DbException.getInternalError(
                    "Incompatible key type, expected " + keyType + " but got "
                            + map.getKeyType() + " for map " + mapName);
        }
        return map;
    }

    /**
     * A cursor.
     */
    static final class SecondIndexCursor implements Cursor, AutoCloseable {

        private final SessionLocal       session;
        private final MDBKeyCursor<SearchRow> it;
        private final MDBTable           mdbTable;
        private       SearchRow           current;
        private       Row                 row;

        SecondIndexCursor(SessionLocal session, MDBKeyCursor<SearchRow> it, MDBTable mdbTable) {
            this.session = session;
            this.it = it;
            this.mdbTable = mdbTable;
        }

        @Override
        public Row get() {
            if (row == null) {
                SearchRow r = getSearchRow();
                if (r != null) {
                    long k = r.getKey();
                    row = this.mdbTable.getRow(session, k);
                }
            }
            return row;
        }

        @Override
        public SearchRow getSearchRow() {
            return current;
        }

        @Override
        public boolean next() {
            if (it.hasNext()) {
                current = it.next();
                row = null;
                return current != null;
            } else {
                return false;
            }
        }

        @Override
        public boolean previous() {
            throw DbException.getUnsupportedException("previous");
        }

        @Override
        public void close() {
            this.it.close();
        }

    }

    private static final class Source implements AutoCloseable {

        private final MDBKeyCursor<SearchRow> iterator;

        SearchRow currentRowData;

        public Source(MDBKeyCursor<SearchRow> iterator) {
            assert iterator.hasNext();
            this.iterator = iterator;
            this.currentRowData = iterator.next();
        }

        public boolean hasNext() {
            boolean result = iterator.hasNext();
            if(result) {
                currentRowData = iterator.next();
            } else {
                this.iterator.close();
            }
            return result;
        }

        public SearchRow next() {
            return currentRowData;
        }

        @Override
        public void close() {
            this.iterator.close();
        }

        static final class Comparator implements java.util.Comparator<Source> {

            private final DataType<SearchRow> type;

            public Comparator(DataType<SearchRow> type) {
                this.type = type;
            }

            @Override
            public int compare(Source one, Source two) {
                return type.compare(one.currentRowData, two.currentRowData);
            }
        }
    }

}
