package org.h2.storage.db;

import org.h2.command.ddl.CreateTableData;
import org.h2.storage.tx.Tx;
import org.h2.table.TableBase;

/**
 * A table stored in a MVStore or MDBStore etc.
 */
public abstract class StoreTable extends TableBase {

    public StoreTable(CreateTableData data) {
        super(data);
    }

    public abstract boolean getContainsLargeObject();


    /**
     * Get a new transaction.
     *
     * @return the transaction
     */
    protected abstract Tx getTransactionBegin();

}
