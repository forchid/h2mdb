/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.command.ddl.CreateTableData;
import org.h2.engine.SessionLocal;
import org.h2.index.Index;
import org.h2.index.IndexType;
import org.h2.mdbstore.MDBStore;
import org.h2.result.Row;
import org.h2.table.Column;
import org.h2.table.IndexColumn;
import org.h2.table.TableBase;
import org.h2.table.TableType;
import org.h2.value.DataType;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A table stored in a MDBStore.
 */
public class MDBTable extends TableBase {

    private final MDBEngine store;

    private final MDBPrimaryIndex primaryIndex;
    private final List<Index> indexes;

    /**
     * Whether the table contains a CLOB or BLOB.
     */
    private final boolean containsLargeObject;

    public MDBTable(CreateTableData data, MDBEngine store) {
        super(data);

        boolean b = false;
        for (Column col : getColumns()) {
            if (DataType.isLargeObject(col.getType().getValueType())) {
                b = true;
                break;
            }
        }
        this.containsLargeObject = b;
        this.store = store;
        this.primaryIndex = new MDBPrimaryIndex(database, this, getId(),
                IndexColumn.wrap(getColumns()), IndexType.createScan(true));
        this.indexes = new CopyOnWriteArrayList<>(new Index[]{ this.primaryIndex });
    }

    MDBStore getTransactionStore() {
        return this.store.getTransactionStore();
    }

    @Override
    public void close(SessionLocal session) {

    }

    @Override
    public Index addIndex(SessionLocal session, String indexName, int indexId, IndexColumn[] cols, int uniqueColumnCount, IndexType indexType, boolean create, String indexComment) {
        return null;
    }

    @Override
    public void removeRow(SessionLocal session, Row row) {

    }

    @Override
    public long truncate(SessionLocal session) {
        return 0;
    }

    @Override
    public void addRow(SessionLocal session, Row row) {

    }

    @Override
    public void checkSupportAlter() {

    }

    @Override
    public TableType getTableType() {
        return null;
    }

    @Override
    public Index getScanIndex(SessionLocal session) {
        return null;
    }

    @Override
    public List<Index> getIndexes() {
        return List.of();
    }

    @Override
    public long getMaxDataModificationId() {
        return 0;
    }

    @Override
    public boolean isDeterministic() {
        return false;
    }

    @Override
    public boolean canGetRowCount(SessionLocal session) {
        return false;
    }

    @Override
    public boolean canDrop() {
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
