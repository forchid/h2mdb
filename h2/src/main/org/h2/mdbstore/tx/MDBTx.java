package org.h2.mdbstore.tx;

import org.h2.engine.IsolationLevel;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.MDBSession;
import static org.h2.mdbstore.tx.MDBTxEngine.*;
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
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A transaction based on MDBStore.
 */
public class MDBTx implements Tx {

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
    final int transactionId;

    /**
     * This is really a transaction identity, because it's not re-used.
     */
    final long sequenceNum;

    /*
     * Transaction state is an atomic composite field:
     * bit  5      : flag whether transaction had rollback(s)
     * bits 4-1   : status
     */
    private final AtomicInteger state = new AtomicInteger(STATUS_CLOSED);

    /**
     * Transaction name.
     */
    private String name;

    /**
     * Indicates whether this transaction was prepared.
     */
    boolean prepared;

    /**
     * How long to wait for blocking transaction to commit or rollback.
     */
    int timeoutMillis;

    /**
     * Identification of the owner of this transaction,
     * usually the owner is a database session.
     */
    private final int ownerId;

    /**
     * Blocking transaction, if any
     */
    private volatile Tx blockingTransaction;

    /**
     * Map on which this transaction is blocked.
     */
    private String blockingMapName;

    /**
     * Key in blockingMap on which this transaction is blocked.
     */
    private Object blockingKey;

    /**
     * Whether other transaction(s) are waiting for this to close.
     */
    private volatile boolean notificationRequested;

    /**
     * Map of transactional maps for this transaction
     */
    private final Map<String, MDBMap<?,?>> transactionMaps = new HashMap<>();

    /**
     * The current isolation level.
     */
    final IsolationLevel isolationLevel;

    MDBSession mdbSession;

    MDBTx(MDBTxEngine txEngine, int transactionId, long sequenceNum, int status, int timeoutMillis,
          int ownerId, IsolationLevel isolationLevel, RollbackListener listener) {
        this.txEngine = txEngine;
        this.transactionId = transactionId;
        this.sequenceNum = sequenceNum;
        this.state.set(status);
        setTimeoutMillis(timeoutMillis);
        this.ownerId = ownerId;
        this.isolationLevel = isolationLevel;
        this.listener = listener;
    }

    @Override
    public void prepare() {
        setStatus(STATUS_PREPARED);
        this.prepared = true;
    }

    @Override
    public void commit() {
        assert !this.txEngine.isTransactionClosed(this.transactionId);
        setStatus(STATUS_COMMITTED);
        this.txEngine.commit(this);
        markTransactionEnd();
        close(null);
    }

    @Override
    public void rollback() {
        markTransactionEnd();
        Throwable ex = null;
        boolean wasActive = false;
        try {
            int lastState = setStatus(STATUS_ROLLED_BACK);
            wasActive = isActive(getStatus(lastState));
            this.txEngine.rollback(this);
        } catch (Throwable e) {
            if (wasActive) {
                ex = e;
                throw e;
            }
        } finally {
            if (wasActive) {
                close(ex);
            }
        }
    }

    @Override
    public long setSavepoint() {
        if (this.mdbSession == null) {
            return this.txEngine.setSavepoint();
        } else {
            return this.mdbSession.setSavepoint();
        }
    }

    @Override
    public void rollbackToSavepoint(long savepointId) {
        if (this.mdbSession == null) this.txEngine.rollbackToSavepoint(savepointId);
        else this.mdbSession.rollbackToSavepoint(savepointId);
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
        return getStatus(this.state.get());
    }

    @Override
    public boolean hasChanges() {
        if (this.mdbSession == null) return this.txEngine.hasChanges();
        else return this.mdbSession.hasChanges();
    }

    @Override
    public int getBlockerId() {
        MDBTx blocker = (MDBTx)this.blockingTransaction;
        return blocker == null ? 0 : blocker.ownerId;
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
        this.timeoutMillis = timeoutMillis > 0 ?
                timeoutMillis : this.txEngine.timeoutMillis;
        if (this.mdbSession != null) {
            this.mdbSession.setLockTimeout(this.timeoutMillis);
        }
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

        MDBSession session = this.mdbSession;
        @SuppressWarnings("unchecked")
        MDBMap<String, DataType<?>> r = (MDBMap<String, DataType<?>>)txMaps.get(TYPE_REGISTRY_NAME);
        if (r == null) {
            r = this.txEngine.openTypeRegistry(session);
            txMaps.put(r.getName(), r);
        }
        MDBTxEngine.TxMapBuilder<K, V> builder = this.txEngine.createTxMapBuilder(r, keyType, valueType);

        if (session == null) map = this.txEngine.openMap(name, builder);
        else map = session.openMap(name, builder);
        txMaps.put(name, map);

        return map;
    }

    public <M extends MDBMap<K, V>, K, V> MDBMap<K, V> openMap(String name, MDBMap.MapBuilder<M, K, V> builder) {
        @SuppressWarnings("unchecked")
        MDBMap<K, V> map = (MDBMap<K, V>)this.transactionMaps.get(name);
        if (map != null) {
            return map;
        }

        if (this.mdbSession == null) map = this.txEngine.openMap(name, builder);
        else map = this.mdbSession.openMap(name, builder);
        this.transactionMaps.put(name, map);

        return map;
    }

    void notifyAllWaitingTransactions() {
        if (this.notificationRequested) {
            synchronized (this) {
                notifyAll();
            }
        }
    }

    private void markTransactionEnd() {
        // noop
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

    void close(Throwable ex) {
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

    /**
     * Transition this transaction into a closed state.
     */
    void closeIt() {
        this.transactionMaps.clear();
        setStatus(STATUS_CLOSED);
    }

    /**
     * Changes transaction status to a specified value
     * @param status to be set
     * @return transaction state as it was before status change
     */
    private int setStatus(int status) {
        while (true) {
            int currentState = this.state.get();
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
            if (this.state.compareAndSet(currentState, newState)) {
                return currentState;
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
        if (this.mdbSession == null) {
            this.txEngine.removeMap(name);
        } else {
            this.mdbSession.removeMap(name);
        }
        this.transactionMaps.remove(name);
    }

    public <K, V> void removeMap(MDBMap<K, V> map) {
        if (this.mdbSession == null) {
            this.txEngine.removeMap(map);
        } else {
            this.mdbSession.removeMap(map);
        }
        this.transactionMaps.remove(map.getName());
    }

    public boolean hasMap(String name) {
        if (this.transactionMaps.containsKey(name)) {
            return true;
        }
        if (this.mdbSession == null) {
            return this.txEngine.hasMap(name);
        } else {
            return this.mdbSession.hasMap(name);
        }
    }

    public Set<String> getMapNames() {
        if (this.mdbSession == null) {
            return this.txEngine.getMapNames();
        } else {
            return this.mdbSession.getMapNames();
        }
    }

}
