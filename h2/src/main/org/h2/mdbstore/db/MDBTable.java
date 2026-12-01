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
import org.h2.mdbstore.tx.MDBTx;
import org.h2.mdbstore.tx.MDBTxEngine;
import org.h2.message.DbException;
import org.h2.message.Trace;
import org.h2.result.Row;
import org.h2.storage.tx.Tx;
import org.h2.storage.db.StoreTable;
import org.h2.table.Column;
import org.h2.table.IndexColumn;
import org.h2.table.TableType;
import org.h2.value.DataType;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A table stored in a MDBStore.
 */
public class MDBTable extends StoreTable {

    private final Trace traceLock;
    private final AtomicInteger changesUntilAnalyze;
    private int nextAnalyze;
    private final MDBEngine store;
    private final MDBTxEngine txEngine;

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
        this.nextAnalyze = super.database.getSettings().analyzeAuto;
        this.changesUntilAnalyze = this.nextAnalyze <= 0 ? null : new AtomicInteger(this.nextAnalyze);
        this.store = store;
        this.txEngine = store.getTransactionStore();
        this.traceLock = super.database.getTrace(Trace.LOCK);

        this.primaryIndex = new MDBPrimaryIndex(super.database, this, getId(),
                IndexColumn.wrap(getColumns()), IndexType.createScan(true));
        this.indexes = new CopyOnWriteArrayList<>(new Index[]{ this.primaryIndex });
    }

    MDBTxEngine getTransactionStore() {
        return this.store.getTransactionStore();
    }

    public String getMapName() {
        return this.primaryIndex.getMapName();
    }

    @Override
    public boolean getContainsLargeObject() {
        return this.containsLargeObject;
    }

    @Override
    protected Tx getTransactionBegin() {
        return this.txEngine.begin();
    }

    @Override
    public void close(SessionLocal session) {
        // ignore
    }

    @Override
    public Index addIndex(SessionLocal session, String indexName, int indexId, IndexColumn[] cols,
                          int uniqueColumnCount, IndexType indexType, boolean create, String indexComment) {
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
        MDBTx t = (MDBTx)session.getTransaction();
        long savepoint = t.setSavepoint();
        try {
            for (Index index : this.indexes) {
                index.add(session, row);
            }
        } catch (Throwable e) {
            try {
                t.rollbackToSavepoint(savepoint);
            } catch (Throwable nested) {
                e.addSuppressed(nested);
            }
            throw DbException.convert(e);
        }
        session.registerTableAsUpdated(this);
        analyzeIfRequired(session);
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

    private void analyzeIfRequired(SessionLocal session) {
        if (this.changesUntilAnalyze != null) {
            if (this.changesUntilAnalyze.decrementAndGet() == 0) {
                if (this.nextAnalyze <= Integer.MAX_VALUE / 2) {
                    this.nextAnalyze *= 2;
                }
                this.changesUntilAnalyze.set(this.nextAnalyze);
                session.markTableForAnalyze(this);
            }
        }
    }

}
