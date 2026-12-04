/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.engine.SessionLocal;
import org.h2.index.Index;
import org.h2.index.IndexType;
import org.h2.mdbstore.MDBMap;
import org.h2.result.Row;
import org.h2.table.IndexColumn;
import org.h2.table.Table;

import java.util.List;

/**
 * An index that stores the data in an MDBStore.
 */
public abstract class MDBIndex<K,V> extends Index {

    protected MDBIndex(Table newTable, int id, String name, IndexColumn[] newIndexColumns,
                       int uniqueColumnCount, IndexType newIndexType) {
        super(newTable, id, name, newIndexColumns, uniqueColumnCount, newIndexType);
    }

    public abstract MDBMap<K, V> getStoreMap();

    protected MDBMap<K, V> getMap(SessionLocal session) {
        // Ensure that a transaction is existing.
        session.getTransaction();
        return getStoreMap();
    }

    /**
     * Add the rows to a temporary storage (not to the index yet). The rows are
     * sorted by the index columns. This is to more quickly build the index.
     *
     * @param rows the rows
     * @param bufferName the name of the temporary storage
     */
    public abstract void addRowsToBuffer(List<Row> rows, String bufferName);

    /**
     * Add all the index data from the buffers to the index. The index will
     * typically use merge sort to add the data more quickly in sorted order.
     *
     * @param bufferNames the names of the temporary storage
     */
    public abstract void addBufferedRows(List<String> bufferNames);

}
