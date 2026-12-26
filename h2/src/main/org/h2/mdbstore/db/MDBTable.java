/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.api.DatabaseEventListener;
import org.h2.api.ErrorCode;
import org.h2.command.ddl.CreateTableData;
import org.h2.constraint.Constraint;
import org.h2.constraint.ConstraintReferential;
import org.h2.engine.Constants;
import org.h2.engine.Database;
import org.h2.engine.SessionLocal;
import org.h2.index.Cursor;
import org.h2.index.Index;
import org.h2.index.IndexType;
import org.h2.mdbstore.tx.MDBTx;
import org.h2.mdbstore.tx.MDBTxEngine;
import org.h2.message.DbException;
import org.h2.mode.DefaultNullOrdering;
import org.h2.result.Row;
import org.h2.result.SearchRow;
import org.h2.result.SortOrder;
import org.h2.schema.TriggerObject;
import org.h2.storage.db.StoreTable;
import org.h2.table.Column;
import org.h2.table.IndexColumn;
import org.h2.table.Table;
import org.h2.table.TableType;
import org.h2.util.IOUtils;
import org.h2.util.Utils;
import org.h2.value.DataType;
import org.h2.value.TypeInfo;
import org.lmdbjava.LmdbException;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import static java.util.concurrent.atomic.AtomicReferenceFieldUpdater.*;

/**
 * A lock-free table stored in a MDBStore.
 */
public class MDBTable extends StoreTable {

    private static final AtomicReferenceFieldUpdater<MDBTable, SessionLocal> lockExclusiveSessionUpdater
            = newUpdater(MDBTable.class, SessionLocal.class, "lockExclusiveSession");

    private final AtomicInteger changesUntilAnalyze;
    private int nextAnalyze;
    private final MDBStoreEngine store;
    private final MDBTxEngine txEngine;

    private Column rowIdColumn;

    private final MDBPrimaryIndex primaryIndex;
    private final List<Index> indexes;

    /**
     * Whether the table contains a CLOB or BLOB.
     */
    private final boolean containsLargeObject;
    /**
     * The session (if any) that has exclusively locked this table.
     */
    private volatile SessionLocal lockExclusiveSession;

    public MDBTable(CreateTableData data, MDBStoreEngine store) {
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

        this.primaryIndex = new MDBPrimaryIndex(data.session, this, getId(),
                IndexColumn.wrap(getColumns()), IndexType.createScan(true));
        this.indexes = new CopyOnWriteArrayList<>(new Index[]{ this.primaryIndex });
    }

    public String getMapName() {
        return this.primaryIndex.getMapName();
    }

    @Override
    public void fireCommit() {
        List<TriggerObject> triggers = getTriggers();
        if (triggers != null) {
            for (TriggerObject trigger : triggers) {
                trigger.fireCommit();
            }
        }
    }

    @Override
    public void fireRollback() {
        List<TriggerObject> triggers = getTriggers();
        if (triggers != null) {
            for (TriggerObject trigger : triggers) {
                trigger.fireRollback();
            }
        }
    }

    @Override
    public boolean getContainsLargeObject() {
        return this.containsLargeObject;
    }

    @Override
    public Row getRow(SessionLocal session, long key) {
        return this.primaryIndex.getRow(session, key);
    }

    @Override
    protected MDBTx getTransactionBegin() {
        return this.txEngine.begin();
    }

    @Override
    public void close(SessionLocal session) {
        // ignore
    }

    @Override
    public Index addIndex(SessionLocal session, String indexName, int indexId, IndexColumn[] cols,
                          int uniqueColumnCount, IndexType indexType, boolean create, String indexComment) {
        cols = prepareColumns(super.database, cols, indexType);
        boolean isSessionTemporary = isTemporary() && !isGlobalTemporary();
        if (!isSessionTemporary) {
            super.database.lockMeta(session);
        }
        MDBIndex<?,?> index;
        int mainIndexColumn = this.primaryIndex.getMainIndexColumn() != SearchRow.ROWID_INDEX
                                ? SearchRow.ROWID_INDEX : getMainIndexColumn(indexType, cols);
        boolean starting = super.database.isStarting();
        if (starting) {
            // if index does exist as a separate map it can't be a delegate
            MDBTx tx = (MDBTx)session.getTransaction();
            if (tx.hasMap("index." + indexId)) {
                // we can not reuse primary index
                mainIndexColumn = SearchRow.ROWID_INDEX;
            }
        } else if (this.primaryIndex.getRowCountMax(session) != 0) {
            mainIndexColumn = SearchRow.ROWID_INDEX;
        }

        if (mainIndexColumn != SearchRow.ROWID_INDEX) {
            this.primaryIndex.setMainIndexColumn(mainIndexColumn);
            index = new MDBDelegateIndex(this, indexId, indexName, this.primaryIndex, indexType);
        } else if (indexType.isSpatial()) {
            index = new MDBSpatialIndex(session, this, indexId, indexName,
                    cols, uniqueColumnCount, indexType);
        } else {
            index = new MDBSecondaryIndex(session, this, indexId, indexName,
                    cols, uniqueColumnCount, indexType);
        }
        if (!starting && index.needRebuild()) {
            rebuildIndex(session, index, indexName);
        }
        index.setTemporary(isTemporary());
        if (getId() != 0 && index.getCreateSQL() != null) {
            index.setComment(indexComment);
            if (isSessionTemporary) {
                session.addLocalTempTableIndex(index);
            } else {
                super.database.addSchemaObject(session, index);
            }
        }
        this.indexes.add(index);
        setModified();
        return index;
    }

    @Override
    public void removeRow(SessionLocal session, Row row) {
        // Here don't use the savepoint or nested tx for its poor perf
        // in LMDB when batch removal.
        try {
            List<Index> indexes = this.indexes;
            int i = indexes.size();
            while (i > 0) {
                Index index = indexes.get(--i);
                index.remove(session, row);
            }
        } catch (Throwable e) {
            throw DbException.convert(e);
        }
        session.registerTableAsUpdated(this);
        analyzeIfRequired(session);
    }

    @Override
    public long truncate(SessionLocal session) {
        long result = getRowCountApproximation(session);
        for (int i = this.indexes.size() - 1; i >= 0; i--) {
            Index index = this.indexes.get(i);
            index.truncate(session);
        }
        syncLastModificationIdWithDatabase();
        if (this.changesUntilAnalyze != null) {
            this.changesUntilAnalyze.set(this.nextAnalyze);
        }
        return result;
    }

    @Override
    public void addRow(SessionLocal session, Row row) {
        boolean newBound = session.tryBindLobStorage();
        try {
            // Here don't use the savepoint or nested tx for its poor perf
            // in LMDB when batch insertion.
            List<Index> indexes = this.indexes;
            int i = 0;
            try {
                for (Index index : indexes) {
                    index.add(session, row);
                    ++i;
                }
            } catch (Throwable e) {
                // Here do rollback for handling duplicated key.
                try {
                    while (i > 0) {
                        Index index = indexes.get(--i);
                        index.remove(session, row);
                    }
                } catch (Throwable ex) {
                    // Here can't handle `e` by duplicated key for index
                    // consistency, so must throw `ex` instead of `e`,
                    // then rollback the whole transaction on the top level.
                    ex.addSuppressed(e);
                    throw DbException.convert(ex);
                }
                throw DbException.convert(e);
            }
            session.registerTableAsUpdated(this);
            analyzeIfRequired(session);
        } finally {
            if (newBound) {
                session.unbindLobStorage();
            }
        }
    }

    @Override
    public int getMainIndexColumn() {
        return this.primaryIndex.getMainIndexColumn();
    }

    @Override
    public void updateRow(SessionLocal session, Row oldRow, Row newRow) {
        newRow.setKey(oldRow.getKey());
        // Here don't use the savepoint or nested tx for its poor perf
        // in LMDB when batch insertion or removal.
        try {
            for (Index index : this.indexes) {
                index.update(session, oldRow, newRow);
            }
        } catch (Throwable e) {
            throw DbException.convert(e);
        }
        session.registerTableAsUpdated(this);
        analyzeIfRequired(session);
    }

    @Override
    public void checkSupportAlter() {
        // ok
    }

    @Override
    public Column getRowIdColumn() {
        if (this.rowIdColumn == null) {
            this.rowIdColumn = new Column(Column.ROWID, TypeInfo.TYPE_BIGINT, this, SearchRow.ROWID_INDEX);
            this.rowIdColumn.setRowId(true);
            this.rowIdColumn.setNullable(false);
        }
        return this.rowIdColumn;
    }

    @Override
    public TableType getTableType() {
        return TableType.TABLE;
    }

    @Override
    public Index getScanIndex(SessionLocal session) {
        return this.primaryIndex;
    }

    @Override
    public List<Index> getIndexes() {
        return this.indexes;
    }

    @Override
    public boolean isDeterministic() {
        return true;
    }

    @Override
    public boolean isLockedExclusively() {
        return lockExclusiveSessionUpdater.get(this) != null;
    }

    /**
     * Check if the table is exclusively locked by this session.
     *
     * @param session the session
     * @return true if it is
     */
    @Override
    public boolean isLockedExclusivelyBy(SessionLocal session) {
        return lockExclusiveSessionUpdater.get(this) == session
                || isBlockerSelf(session);
    }

    private static boolean isBlockerSelf(SessionLocal session) {
        MDBTx tx = (MDBTx) session.getTransaction();
        return tx.isBlockerSelf();
    }

    @Override
    public boolean lock(SessionLocal session, int lockType) {
        if (super.database.getLockMode() == Constants.LOCK_MODE_OFF) {
            session.registerTableAsUpdated(this);
            return false;
        }
        if (lockType == Table.READ_LOCK) {
            return false;
        }

        if (lockExclusiveSessionUpdater.get(this) == session) {
            return true;
        } else if (isBlockerSelf(session)) {
            lockExclusiveSessionUpdater.set(this, session);
            session.registerTableAsLocked(this);
            return true;
        }
        MDBTx tx = (MDBTx) session.getTransaction();
        if (tx.isReadOnly()) {
            tx.markAborted();
            String m = "try to lock a table exclusively";
            throw DbException.get(ErrorCode.WRITE_READ_ONLY_TRANSACTION, m);
        }
        tx.openMap(getMapName());
        lockExclusiveSessionUpdater.set(this, session);
        session.registerTableAsLocked(this);

        return true;
    }

    @Override
    public void unlock(SessionLocal s) {
        if (super.database != null) {
            lockExclusiveSessionUpdater.compareAndSet(this, s, null);
        }
    }

    @Override
    public boolean canGetRowCount(SessionLocal session) {
        return true;
    }

    @Override
    public boolean canTruncate() {
        if (getCheckForeignKeyConstraints() && super.database.getReferentialIntegrity()) {
            for (Constraint c : getConstraints()) {
                if (c.getConstraintType() == Constraint.Type.REFERENTIAL) {
                    ConstraintReferential ref = (ConstraintReferential) c;
                    if (ref.getRefTable() == this) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    @Override
    public boolean canDrop() {
        return true;
    }

    @Override
    public void removeChildrenAndResources(SessionLocal session) {
        if (this.containsLargeObject) {
            truncate(session);
            super.database.getLobStorage().removeAllForTable(getId());
            super.database.lockMeta(session);
        }
        super.database.getStore().removeTable(this);
        super.removeChildrenAndResources(session);
        // Remove scan index (at position 0 on the list) last
        while (this.indexes.size() > 1) {
            Index index = this.indexes.get(1);
            index.remove(session);
            if (index.getName() != null) {
                super.database.removeSchemaObject(session, index);
            }
            // needed for session temporary indexes
            this.indexes.remove(index);
        }
        this.primaryIndex.remove(session);
        this.indexes.clear();
        close(session);
        invalidate();
    }

    @Override
    protected void invalidate() {
        super.invalidate();
        lockExclusiveSessionUpdater.set(this, null);
    }

    @Override
    public long getRowCount(SessionLocal session) {
        return this.primaryIndex.getRowCount(session);
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        return this.primaryIndex.getRowCountApproximation(session);
    }

    private void syncLastModificationIdWithDatabase() {
        long nextModificationDataId = super.database.getNextModificationDataId();
        setModificationDataId(nextModificationDataId);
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

    /**
     * Prepares columns of an index.
     *
     * @param database the database
     * @param cols the index columns
     * @param indexType the type of index
     * @return the prepared columns with flags set
     */
    private static IndexColumn[] prepareColumns(Database database, IndexColumn[] cols, IndexType indexType) {
        if (indexType.isPrimaryKey()) {
            for (IndexColumn c : cols) {
                Column column = c.column;
                if (column.isNullable()) {
                    throw DbException.get(ErrorCode.COLUMN_MUST_NOT_BE_NULLABLE_1, column.getName());
                }
            }
            for (IndexColumn c : cols) {
                c.column.setPrimaryKey(true);
            }
        } else if (!indexType.isSpatial()) {
            int i = 0, l = cols.length;
            while (i < l && (cols[i].sortType & (SortOrder.NULLS_FIRST | SortOrder.NULLS_LAST)) != 0) {
                i++;
            }
            if (i != l) {
                cols = cols.clone();
                DefaultNullOrdering defaultNullOrdering = database.getDefaultNullOrdering();
                for (; i < l; i++) {
                    IndexColumn oldColumn = cols[i];
                    int sortTypeOld = oldColumn.sortType;
                    int sortTypeNew = defaultNullOrdering.addExplicitNullOrdering(sortTypeOld);
                    if (sortTypeNew != sortTypeOld) {
                        IndexColumn newColumn = new IndexColumn(oldColumn.columnName, sortTypeNew);
                        newColumn.column = oldColumn.column;
                        cols[i] = newColumn;
                    }
                }
            }
        }
        return cols;
    }

    private void rebuildIndex(SessionLocal session, MDBIndex<?,?> index, String indexName) {
        try {
            if (!session.getDatabase().isPersistent() || index instanceof MDBSpatialIndex) {
                // in-memory
                rebuildIndexBuffered(session, index);
            } else {
                rebuildIndexBlockMerge(session, index);
            }
        } catch (Throwable e) {
            session.markTransactionAborted();
            getSchema().freeUniqueName(indexName);
            try {
                index.remove(session);
            } catch (DbException ex) {
                // this could happen, for example on failure in the storage
                // but if that is not the case it means
                // there is something wrong with the database
                this.trace.error(ex, "could not remove index");
                e.addSuppressed(ex);
            }
            throw DbException.convert(e);
        }
    }

    private void rebuildIndexBuffered(SessionLocal session, Index index) {
        Index scan = getScanIndex(session);
        long remaining = scan.getRowCount(session);
        long total = remaining;
        Cursor cursor = scan.find(session, null, null, false);
        long i = 0;
        int bufferSize = (int) Math.min(total, super.database.getMaxMemoryRows());
        ArrayList<Row> buffer = new ArrayList<>(bufferSize);
        String n = getName() + ':' + index.getName();
        while (cursor.next()) {
            Row row = cursor.get();
            buffer.add(row);
            super.database.setProgress(DatabaseEventListener.STATE_CREATE_INDEX, n, i++, total);
            if (buffer.size() >= bufferSize) {
                addRowsToIndex(session, buffer, index);
            }
            remaining--;
        }
        addRowsToIndex(session, buffer, index);
        if (remaining != 0) {
            throw DbException.getInternalError("rowcount remaining=" + remaining + ' ' + getName());
        }
    }

    private void rebuildIndexBlockMerge(SessionLocal session, MDBIndex<?,?> index) {
        // Read entries in memory, sort them, write to a new map (in sorted
        // order); repeat (using a new map for every block of 1 MB) until all
        // record are read. Merge all maps to the target (using merge sort;
        // duplicates are detected in the target). For randomly ordered data,
        // this should use relatively few write operations.
        // A possible optimization is: change the buffer size from "row count"
        // to "amount of memory", and buffer index keys instead of rows.
        Index scan = getScanIndex(session);
        long remaining = scan.getRowCount(session);
        long total = remaining;
        int bufferSize = (int) Math.min(total, super.database.getMaxMemoryRows() / 2);
        ArrayList<Row> buffer = new ArrayList<>(bufferSize);
        ArrayList<String> bufferNames = Utils.newSmallArrayList();
        MDBStoreEngine storeEngine = ((MDBStoreEngine) session.getDatabase().getStore());

        Cursor cursor = scan.find(session, null, null, false);
        try {
            long i = 0;
            String n = getName() + ':' + index.getName();
            while (cursor.next()) {
                Row row = cursor.get();
                buffer.add(row);
                super.database.setProgress(DatabaseEventListener.STATE_CREATE_INDEX, n, i++, total);
                if (buffer.size() >= bufferSize) {
                    dumpBufferIntoTempMap(session, index, buffer, storeEngine, bufferNames);
                }
                remaining--;
            }
        } finally {
            IOUtils.closeSilently(cursor);
        }
        if (!bufferNames.isEmpty()) {
            dumpBufferIntoTempMap(session, index, buffer, storeEngine, bufferNames);
            index.addBufferedRows(session, bufferNames);
        } else {
            addRowsToIndex(session, buffer, index);
        }
        if (remaining != 0) {
            throw DbException.getInternalError("rowcount remaining=" + remaining + ' ' + getName());
        }
    }

    private static void dumpBufferIntoTempMap(SessionLocal session, MDBIndex<?,?> index, ArrayList<Row> buffer,
                                              MDBStoreEngine storeEngine, ArrayList<String> bufferNames) {
        sortRows(buffer, index);
        String mapName = storeEngine.nextTemporaryMapName();
        index.addRowsToBuffer(session, buffer, mapName);
        bufferNames.add(mapName);
        buffer.clear();
    }

    /**
     * Appends the specified rows to the specified index.
     *
     * @param session
     *            the session
     * @param list
     *            the rows, list is cleared on completion
     * @param index
     *            the index to append to
     */
    private static void addRowsToIndex(SessionLocal session, ArrayList<Row> list, Index index) {
        sortRows(list, index);
        for (Row row : list) {
            index.add(session, row);
        }
        list.clear();
    }

    /**
     * Sorts the specified list of rows for a specified index.
     *
     * @param list
     *            the list of rows
     * @param index
     *            the index to sort for
     */
    private static void sortRows(ArrayList<? extends SearchRow> list, final Index index) {
        list.sort(index::compareRows);
    }

    public DbException convertException(LmdbException e) {
        return this.store.convertLmdbException(e);
    }

    @Override
    public String toString() {
        return getTraceSQL();
    }

}
