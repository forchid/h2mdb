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
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.tx.MDBTxEngine;
import org.h2.mvstore.db.RowDataType;
import org.h2.mvstore.type.LongDataType;
import org.h2.result.Row;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.storage.tx.Tx;
import org.h2.table.IndexColumn;
import org.h2.table.TableFilter;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A indexed table stored in a MDBStore.
 */
public class MDBPrimaryIndex extends MDBIndex<Long, SearchRow> {

    private final MDBTable mdbTable;
    private final String mapName;
    private final MDBMap<Long, SearchRow> dataMap;

    private final AtomicLong lastKey = new AtomicLong();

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

    public String getMapName() {
        return this.mapName;
    }

    @Override
    public void addRowsToBuffer(List<Row> rows, String bufferName) {

    }

    @Override
    public void addBufferedRows(List<String> bufferNames) {

    }

    @Override
    public void close(SessionLocal session) {

    }

    @Override
    public void add(SessionLocal session, Row row) {

    }

    @Override
    public void remove(SessionLocal session, Row row) {

    }

    @Override
    public Cursor find(SessionLocal session, SearchRow first, SearchRow last, boolean reverse) {
        return null;
    }

    @Override
    public double getCost(SessionLocal session, int[] masks, TableFilter[] filters, int filter,
                          SortOrder sortOrder, AllColumnsForPlan allColumnsSet, boolean isSelectCommand) {
        return 0;
    }

    @Override
    public void remove(SessionLocal session) {

    }

    @Override
    public void truncate(SessionLocal session) {

    }

    @Override
    public boolean needRebuild() {
        return false;
    }

    @Override
    public long getRowCount(SessionLocal session) {
        return 0;
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        return 0;
    }

}
