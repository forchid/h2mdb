/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.api.ErrorCode;
import org.h2.engine.SessionLocal;
import org.h2.index.Index;
import org.h2.index.IndexType;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.tx.MDBTx;
import org.h2.message.DbException;
import org.h2.result.Row;
import org.h2.table.IndexColumn;
import org.h2.table.Table;
import org.lmdbjava.LmdbException;

import java.util.List;

/**
 * An index that stores the data in an MDBStore.
 */
public abstract class MDBIndex<K,V> extends Index {

    protected final String mapName;

    protected MDBIndex(Table newTable, int id, String name, IndexColumn[] newIndexColumns,
                       int uniqueColumnCount, IndexType newIndexType, String mapName) {
        super(newTable, id, name, newIndexColumns, uniqueColumnCount, newIndexType);
        this.mapName = mapName;
    }

    public String getMapName() {
        return this.mapName;
    }

    /**
     * Get or open the current transaction map.
     *
     * @param session the current session
     * @return the transaction map
     */
    protected MDBMap<K, V> getMap(SessionLocal session) {
        // Ensure that a transaction is existing.
        MDBTx tx = (MDBTx)session.getTransaction();
        return tx.openMap(getMapName());
    }

    protected <M extends MDBMap<K, V>> MDBMap<K, V> getMap(SessionLocal session,
                                                           MDBMap.MapBuilder<M, K, V> builder) {
        // Ensure that a transaction is existing.
        MDBTx tx = (MDBTx)session.getTransaction();
        return tx.openMap(getMapName(), builder);
    }

    @Override
    public boolean needRebuild() {
        return true;
    }

    @Override
    public long getRowCount(SessionLocal session) {
        return getMap(session).sizeAsLong();
    }

    @Override
    public long getRowCountApproximation(SessionLocal session) {
        try {
            return getMap(session).sizeAsLongMax();
        } catch (LmdbException e) {
            throw DbException.get(ErrorCode.OBJECT_CLOSED, e);
        }
    }

    /**
     * The maximum number of rows.
     *
     * @return the maximum number of rows
     */
    public long getRowCountMax(SessionLocal session) {
        return getRowCount(session);
    }

    /**
     * Add the rows to a temporary storage (not to the index yet). The rows are
     * sorted by the index columns. This is to more quickly build the index.
     *
     * @param session the current session
     * @param rows the rows
     * @param bufferName the name of the temporary storage
     */
    protected void addRowsToBuffer(SessionLocal session, List<Row> rows, String bufferName) {
        throw DbException.getInternalError();
    }

    /**
     * Add all the index data from the buffers to the index. The index will
     * typically use merge sort to add the data more quickly in sorted order.
     *
     * @param session the current session
     * @param bufferNames the names of the temporary storage
     */
    protected void addBufferedRows(SessionLocal session, List<String> bufferNames) {
        throw DbException.getInternalError();
    }

}
