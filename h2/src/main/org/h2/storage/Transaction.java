/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.storage;

import org.h2.engine.IsolationLevel;
import org.h2.value.VersionedValue;

import java.util.HashSet;

/**
 * A base transaction of MVTransaction, or MDBTransaction etc.
 */
public abstract class Transaction {

    /**
     * The status of a closed transaction (committed or rolled back).
     */
    public static final int STATUS_CLOSED = 0;

    /**
     * The status of an open transaction.
     */
    public static final int STATUS_OPEN = 1;

    /**
     * The status of a prepared transaction.
     */
    public static final int STATUS_PREPARED = 2;

    /**
     * The status of a transaction that has been logically committed or rather
     * marked as committed, because it might be still listed among prepared,
     * if it was prepared for commit. Undo log entries might still exist for it
     * and not all the transaction changes within maps are re-written as committed yet.
     * Nevertheless, those changes should be already viewed by other
     * transactions as committed.
     * This transaction's id can not be re-used until all of the above is completed
     * and transaction is closed.
     * A transactions can be observed in this state when the store was
     * closed while the transaction was not closed yet.
     * When opening a store, such transactions will automatically
     * be processed and closed as committed.
     */
    public static final int STATUS_COMMITTED = 3;

    /**
     * Identification of the owner of this transaction,
     * usually the owner is a database session.
     */
    protected final int ownerId;

    /**
     * Transaction name.
     */
    private String name;

    /**
     * This is really a transaction identity, because it's not re-used.
     */
    protected final long sequenceNum;

    /**
     * The current isolation level.
     */
    protected final IsolationLevel isolationLevel;

    /**
     * Blocking transaction, if any
     */
    protected volatile Transaction blockingTransaction;

    protected Transaction(long sequenceNum, String name, int ownerId, IsolationLevel isolationLevel) {
        this.sequenceNum = sequenceNum;
        this.name = name;
        this.ownerId = ownerId;
        this.isolationLevel = isolationLevel;
    }

    /**
     * Prepare the transaction. Afterward, the transaction can only be
     * committed or completely rolled back.
     */
    public abstract void prepare();

    /**
     * Commit the transaction. Afterward, this transaction is closed.
     */
    public abstract void commit();

    /**
     * Roll the transaction back. Afterward, this transaction is closed.
     */
    public abstract void rollback();

    /**
     * Roll back to the given savepoint. This is only allowed if the
     * transaction is open.
     *
     * @param savepointId the savepoint id
     */
    public abstract void rollbackToSavepoint(long savepointId);

    /**
     * Create a new savepoint.
     *
     * @return the savepoint id
     */
    public abstract long setSavepoint();

    /**
     * Returns whether statement dependencies are currently set.
     *
     * @return whether statement dependencies are currently set
     */
    public abstract boolean hasStatementDependencies();

    /**
     * Mark an entry into a new SQL statement execution within this transaction.
     *
     * @param maps
     *            set of maps used by transaction or statement is about to be executed
     */
    public abstract void markStatementStart(HashSet<StorageMap<Object, VersionedValue<Object>>> maps);

    /**
     * Mark an exit from SQL statement execution within this transaction.
     */
    public abstract void markStatementEnd();

    public abstract int getStatus();

    /**
     * Determine if any database changes were made as part of this transaction.
     *
     * @return true if there are changes to commit, false otherwise
     */
    public abstract boolean hasChanges();

    public int getBlockerId() {
        Transaction blocker = this.blockingTransaction;
        return blocker == null ? 0 : blocker.ownerId;
    }

    public long getSequenceNum() {
        return sequenceNum;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }

    /**
     * Returns the isolation level of this transaction.
     *
     * @return the isolation level of this transaction
     */
    public IsolationLevel getIsolationLevel() {
        return isolationLevel;
    }

    protected boolean isReadCommitted() {
        return isolationLevel == IsolationLevel.READ_COMMITTED;
    }

    /**
     * Whether this transaction has isolation level READ_COMMITTED or below.
     * @return true if isolation level is READ_COMMITTED or READ_UNCOMMITTED
     */
    public boolean allowNonRepeatableRead() {
        return isolationLevel.allowNonRepeatableRead();
    }

    /**
     * Sets the new lock timeout.
     *
     * @param timeoutMillis the new lock timeout in milliseconds
     */
    public abstract void setTimeoutMillis(int timeoutMillis);

}
