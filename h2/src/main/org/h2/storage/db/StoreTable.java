package org.h2.storage.db;

import org.h2.command.ddl.CreateTableData;
import org.h2.storage.tx.Tx;
import org.h2.table.TableBase;

import java.util.concurrent.atomic.AtomicLong;

/**
 * A table stored in a MVStore or MDBStore etc.
 */
public abstract class StoreTable extends TableBase {

    private final AtomicLong lastModificationId = new AtomicLong();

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

    @Override
    public long getMaxDataModificationId() {
        return this.lastModificationId.get();
    }

    // Field lastModificationId can not be just a volatile, because window of opportunity
    // between reading database's modification id and storing this value in the field
    // could be exploited by another thread.
    // Second thread may do the same with possibly bigger (already advanced)
    // modification id, and when first thread finally updates the field, it will
    // result in lastModificationId jumping back.
    // This is, of course, unacceptable.
    public void setModificationDataId(long nextModificationDataId) {
        long currentId;
        do {
            currentId = this.lastModificationId.get();
        } while (nextModificationDataId > currentId &&
                !this.lastModificationId.compareAndSet(currentId, nextModificationDataId));
    }

}
