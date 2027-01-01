package org.h2.mdbstore.tx;

import org.h2.engine.CastDataProvider;
import org.h2.engine.IsolationLevel;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.MDBSession;
import static org.h2.mdbstore.tx.MDBTxEngine.*;

import org.h2.message.DbException;
import org.h2.mvstore.type.DataType;
import org.h2.storage.StoreMap;
import org.h2.storage.tx.RollbackListener;
import org.h2.storage.tx.Tx;
import org.h2.value.VersionedValue;
import org.lmdbjava.LmdbException;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * A transaction based on MDBStore.
 */
public class MDBTx implements Tx {

    private static final AtomicIntegerFieldUpdater<MDBTx> stateUpdater
            = AtomicIntegerFieldUpdater.newUpdater(MDBTx.class, "state");

    /**
     * The status of a transaction that currently in a process of rolling back
     * to a savepoint.
     */
    private static final int STATUS_ROLLING_BACK = 4;

    /**
     * The status of a transaction that has been rolled back completely.
     */
    private static final int STATUS_ROLLED_BACK  = 5;

    private static final String[] STATUS_NAMES = {
            "CLOSED", "OPEN", "PREPARED", "COMMITTED", "ROLLING_BACK", "ROLLED_BACK"
    };

    private static final int STATUS_BITS = 4;
    private static final int STATUS_MASK = (1 << STATUS_BITS) - 1;

    static final int INVALID_TXID = -1;

    /**
     * The transaction engine.
     */
    final MDBTxEngine txEngine;

    /**
     * Listener for this transaction's rollback changes.
     */
    final RollbackListener listener;

    /**
     * The transaction id.
     * More appropriate name for this field would be "slotId"
     */
    private int transactionId = INVALID_TXID;

    /**
     * This is really a transaction identity, because it's not re-used.
     */
    final long sequenceNum;

    /*
     * Transaction state is an atomic composite field:
     * bit  5      : flag whether transaction had rollback(s)
     * bits 4-1   : status
     */
    private volatile int state;

    // Whether this tx is thread bound or not
    private volatile boolean bound;

    /**
     * Transaction name.
     */
    private String name;

    /**
     * How long to wait for blocking transaction to commit or rollback.
     */
    int timeoutMillis;

    /**
     * Map of transactional maps for this transaction
     */
    private final Map<String, MDBMap<?,?>> transactionMaps = new HashMap<>();

    /**
     * The current isolation level.
     */
    final IsolationLevel isolationLevel;

    final MDBSession mdbSession;

    private volatile boolean aborted;
    private long refCount;

    MDBTx(MDBTxEngine txEngine, int transactionId, long sequenceNum, int status, int timeoutMillis,
          IsolationLevel isolationLevel, RollbackListener listener, MDBSession mdbSession) {
        this.txEngine = txEngine;
        this.transactionId = transactionId;
        this.sequenceNum = sequenceNum;
        stateUpdater.set(this, status);
        this.isolationLevel = isolationLevel;
        this.listener = listener;
        this.mdbSession = mdbSession;
        setTimeoutMillis(timeoutMillis);
    }

    public DbException convertLmdbException(LmdbException e) {
        return this.txEngine.convertLmdbException(e);
    }

    public void setBound(boolean b) {
        this.bound = b;
    }

    /**
     * Whether is this tx is thread bound or not.
     * @return true if the tx is thread bound, otherwise false
     */
    public boolean isBound() {
        return this.bound;
    }

    @Override
    public boolean isReadOnly() {
        return this.mdbSession.isReadOnly();
    }

    @Override
    public boolean isAborted() {
        return this.aborted;
    }

    @Override
    public void markAborted() {
        this.aborted = true;
    }

    @Override
    public long refCount() {
        return this.refCount;
    }

    @Override
    public void incRefCount() {
        this.refCount++;
    }

    @Override
    public long decRefCount() {
        return --this.refCount;
    }

    @Override
    public void prepare() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void commit() {
        assert !this.txEngine.isTransactionClosed(this.transactionId);
        int[] states = setStatus(STATUS_COMMITTED);
        int lastState = states[0];
        boolean wasActive = isActive(getStatus(lastState));
        // Note that the state `STATUS_COMMITTED` is reentrant!
        // So must check whether the transaction is active or not.
        if (wasActive) {
            boolean failed = true;
            try {
                this.txEngine.commit(this);
                failed = false;
            } finally {
                if (failed) {
                    // Try to restore the state to the old if failed to commit.
                    int newState = states[1];
                    stateUpdater.compareAndSet(this, newState, lastState);
                }
            }
            // ok.
            close(null);
        }
    }

    void doCommit() {
        this.mdbSession.commit(true);
    }

    @Override
    public void rollback() {
        // Here active, otherwise failed when calling `setStatus()`.
        // And the `STATUS_ROLLED_BACK` not reentrant, so rollback()
        // is called only once.
        try {
            setStatus(STATUS_ROLLED_BACK);
        } catch (Throwable ignore) {
            // This tx was not active, so ignore it.
            return;
        }
        Throwable ex = null;
        try {
            this.mdbSession.rollback(true);
        } catch (Throwable e) {
            ex = e;
            throw e;
        } finally {
            close(ex);
        }
    }

    @Override
    public long setSavepoint() {
        try {
            return this.mdbSession.setSavepoint();
        } catch (LmdbException e) {
            throw convertLmdbException(e);
        }
    }

    @Override
    public void rollbackToSavepoint(long savepointId) {
        try {
            this.mdbSession.rollbackToSavepoint(savepointId);
            this.aborted = false;
        } catch (LmdbException e) {
            throw convertLmdbException(e);
        }
    }

    @Override
    public boolean hasStatementDependencies() {
        return !this.transactionMaps.isEmpty();
    }

    @Override
    public void markStatementStart(HashSet<StoreMap<Object, VersionedValue<Object>>> maps) {
        // noop
    }

    @Override
    public void markStatementEnd() {
        // noop
    }

    @Override
    public int getStatus() {
        return getStatus(stateUpdater.get(this));
    }

    @Override
    public boolean hasChanges() {
        try {
            return this.mdbSession.hasChanges();
        } catch (LmdbException e) {
            throw convertLmdbException(e);
        }
    }

    @Override
    public int getBlockerId() {
        MDBSession writeSession = this.mdbSession.getWriteSession();
        if (writeSession == null || this.mdbSession == writeSession) {
            return 0;
        }
        Object ownerId = writeSession.getOwnerId();
        return ownerId == null? 0: (Integer)ownerId;
    }

    /**
     * Whether this transaction is the write blocker self or not.
     * @return true if the transaction is the write blocker self, otherwise false
     */
    public boolean isBlockerSelf() {
        return this.mdbSession.getWriteSession() == this.mdbSession;
    }

    @Override
    public long getSequenceNum() {
        return this.sequenceNum;
    }

    @Override
    public void setName(String name) {
        checkNotClosed();
        this.name = name;
    }

    @Override
    public String getName() {
        return this.name;
    }

    @Override
    public IsolationLevel getIsolationLevel() {
        return this.isolationLevel;
    }

    @Override
    public boolean isReadCommitted() {
        return this.isolationLevel == IsolationLevel.READ_COMMITTED;
    }

    @Override
    public boolean allowNonRepeatableRead() {
        return this.isolationLevel.allowNonRepeatableRead();
    }

    @Override
    public void setTimeoutMillis(int timeoutMillis) {
        this.timeoutMillis = timeoutMillis > 0 ? timeoutMillis : this.txEngine.timeoutMillis;
        this.mdbSession.setLockTimeout(this.timeoutMillis);
    }

    @Override
    public <K, V> MDBMap<K, V> openMap(String name) {
        return openMap(name, null, null);
    }

    @Override
    public <K, V> MDBMap<K, V> openMap(String name, DataType<K> keyType, DataType<V> valueType) {
        Map<String, MDBMap<?, ?>> txMaps = this.transactionMaps;
        @SuppressWarnings("unchecked")
        MDBMap<K, V> map = (MDBMap<K, V>)txMaps.get(name);
        if (map != null) {
            return map;
        }

        @SuppressWarnings("unchecked")
        MDBMap<String, DataType<?>> r = (MDBMap<String, DataType<?>>)txMaps.get(TYPE_REGISTRY_NAME);
        if (r == null) {
            r = this.txEngine.openTypeRegistry(this.mdbSession);
            txMaps.put(r.getName(), r);
        }
        MDBTxEngine.TxMapBuilder<K, V> builder = this.txEngine.createTxMapBuilder(r, keyType, valueType);

        map = this.mdbSession.openMap(name, builder);
        txMaps.put(name, map);

        return map;
    }

    public <M extends MDBMap<K, V>, K, V> MDBMap<K, V> openMap(String name, MDBMap.MapBuilder<M, K, V> builder) {
        @SuppressWarnings("unchecked")
        MDBMap<K, V> map = (MDBMap<K, V>)this.transactionMaps.get(name);
        if (map != null) {
            return map;
        }

        map = this.mdbSession.openMap(name, builder);
        this.transactionMaps.put(name, map);

        return map;
    }

    /**
     * Check whether this transaction is open or prepared.
     */
    private void checkNotClosed() {
        if (getStatus() == STATUS_CLOSED) {
            String message = "Transaction "+ this.transactionId +" is closed";
            throw new LmdbException(message);
        }
    }

    private void close(Throwable ex) {
        try {
            this.txEngine.endTransaction(this);
        } catch (Throwable e) {
            if (ex == null) {
                throw e;
            } else {
                ex.addSuppressed(e);
            }
        }
    }

    int getTransactionId() {
        return this.transactionId;
    }

    /**
     * Transition this transaction into a closed state.
     */
    void doClose() {
        this.transactionMaps.clear();
        setStatus(STATUS_CLOSED);
        this.transactionId = INVALID_TXID;
    }

    /**
     * Changes transaction status to a specified value
     * @param status to be set
     * @return transaction states as it was before status change
     *  and the current, or null if the status is `STATUS_ROLLED_BACK`
     *  or `STATUS_CLOSED`.
     *
     * @throws LmdbException if the status not valid
     */
    private int[] setStatus(int status) throws LmdbException {
        int[] states = null;
        if (STATUS_ROLLED_BACK != status && STATUS_CLOSED != status) {
            states = new int[2];
        }

        while (true) {
            int currentState = stateUpdater.get(this);
            int currentStatus = getStatus(currentState);
            boolean valid;
            switch (status) {
                case STATUS_ROLLING_BACK:
                case STATUS_PREPARED:
                    valid = currentStatus == STATUS_OPEN;
                    break;
                case STATUS_COMMITTED:
                    valid = currentStatus == STATUS_OPEN ||
                            currentStatus == STATUS_PREPARED ||
                            // this case is only possible if called
                            // from endLeftoverTransactions()
                            currentStatus == STATUS_COMMITTED;
                    break;
                case STATUS_ROLLED_BACK:
                    valid = currentStatus == STATUS_OPEN ||
                            currentStatus == STATUS_PREPARED ||
                            currentStatus == STATUS_ROLLING_BACK;
                    break;
                case STATUS_CLOSED:
                    valid = currentStatus == STATUS_COMMITTED ||
                            currentStatus == STATUS_ROLLED_BACK ||
                            currentStatus == STATUS_CLOSED;
                    break;
                case STATUS_OPEN:
                default:
                    valid = false;
                    break;
            }
            if (!valid) {
                String fromStatus = getStatusName(currentStatus);
                String toStatus = getStatusName(status);
                String message = "Transaction illegally transitioned from "+ fromStatus +" to "+ toStatus;
                throw new LmdbException(message);
            }
            int newState = composeState(status, hasRollback(currentState));
            if (stateUpdater.compareAndSet(this, currentState, newState)) {
                if (states != null) {
                    states[0] = currentState;
                    states[1] = newState;
                }
                return states;
            }
        }
    }

    private static boolean hasRollback(int state) {
        return (state & (1 << STATUS_BITS)) != 0;
    }

    private static int getStatus(int state) {
        return state & STATUS_MASK;
    }

    private static int composeState(int status, boolean hasRollback) {
        assert (status & ~STATUS_MASK) == 0 : status;

        if (hasRollback) {
            status |= 1 << STATUS_BITS;
        }
        return status;
    }

    private static boolean isActive(int status) {
        return status != STATUS_CLOSED
                && status != STATUS_COMMITTED
                && status != STATUS_ROLLED_BACK;
    }

    private static String getStatusName(int status) {
        return status >= 0 && status < STATUS_NAMES.length ?
                STATUS_NAMES[status] : "UNKNOWN_STATUS_" + status;
    }

    public void removeMap(String name) {
        this.mdbSession.removeMap(name);
        this.transactionMaps.remove(name);
    }

    public <K, V> void removeMap(MDBMap<K, V> map) {
        this.mdbSession.removeMap(map);
        this.transactionMaps.remove(map.getName());
    }

    public boolean hasMap(String name) {
        if (this.transactionMaps.containsKey(name)) {
            return true;
        }
        return this.mdbSession.hasMap(name);
    }

    public Set<String> getMapNames() {
        return this.mdbSession.getMapNames();
    }

    public void setCastDataProviderHandlers(Supplier<CastDataProvider> prepareProvider,
                                            Consumer<CastDataProvider> resumeProvider) {
        this.mdbSession.setCastDataProviderHandlers(prepareProvider, resumeProvider);
    }

    @Override
    public String toString() {
        return "MDBTx#" + this.transactionId +
                "(status " + STATUS_NAMES[getStatus()] +
                ", readOnly " + this.isReadOnly() +
                ", "+ this.mdbSession + ")" ;
    }

}
