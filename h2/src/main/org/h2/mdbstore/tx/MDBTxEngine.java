/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.tx;

import org.h2.api.ErrorCode;
import org.h2.engine.Database;
import org.h2.engine.IsolationLevel;
import org.h2.mdbstore.MDBMap;
import org.h2.mdbstore.MDBSession;
import org.h2.mdbstore.MDBStore;
import org.h2.mdbstore.db.MDBStoreEngine;
import org.h2.message.DbException;
import org.h2.mvstore.DataUtils;
import org.h2.mvstore.type.DataType;
import org.h2.mvstore.type.MetaType;
import org.h2.mvstore.type.ObjectDataType;
import org.h2.mvstore.type.StringDataType;
import org.h2.storage.tx.RollbackListener;
import org.h2.storage.tx.Tx;
import org.h2.storage.tx.TxEngine;
import org.h2.storage.tx.VersionedBitSet;
import org.lmdbjava.LmdbException;
import org.lmdbjava.Txn;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * A store that supports concurrent MVCC read-committed transactions.
 */
public class MDBTxEngine implements TxEngine {

    private static final AtomicIntegerFieldUpdater<MDBTxEngine> stateUpdater
            = AtomicIntegerFieldUpdater.newUpdater(MDBTxEngine.class, "state");

    private static final AtomicReferenceFieldUpdater<MDBTxEngine, VersionedBitSet> openTxsUpdater
            = AtomicReferenceFieldUpdater.newUpdater(MDBTxEngine.class, VersionedBitSet.class, "openTxs");

    private static final AtomicReferenceFieldUpdater<MDBTxEngine, VersionedBitSet> committingTxsUpdater
            = AtomicReferenceFieldUpdater.newUpdater(MDBTxEngine.class, VersionedBitSet.class, "committingTxs");

    private static final int OPEN = 0;
    private static final int INITIALIZING = 1;
    private static final int READY = 2;
    private static final int CLOSING = 3;
    private static final int CLOSED = 4;

    static final String TYPE_REGISTRY_NAME = "_";

    private volatile int state;

    protected final Database db;
    final MDBStoreEngine storeEngine;
    /**
     * The store.
     */
    final MDBStore mdbStore;
    final MetaType<?> metaDataType;

    private final DataType<?> dataType;

    /**
     * Default blocked transaction timeout
     */
    final int timeoutMillis;

    /**
     * Soft limit on the number of concurrently opened transactions.
     * Not really needed but used by some test.
     */
    private int maxTransactionId = MAX_OPEN_TRANSACTIONS;

    /**
     * This BitSet is used as vacancy indicator for transaction slots in transactions[].
     * It provides easy way to find first unoccupied slot, and also allows for copy-on-write
     * non-blocking updates.
     */
    private volatile VersionedBitSet openTxs;

    /**
     * This is intended to be the source of ultimate truth about transaction being committed.
     * Once bit is set, corresponding transaction is logically committed,
     * although it might be plenty of "uncommitted" entries in various maps .
     * Nevertheless, all of those should be considered by other transactions as committed.
     */
    private volatile VersionedBitSet committingTxs;

    /**
     * Array holding all open transaction objects.
     * Position in array is "transaction id". Note that the slot of txs is protected
     * carefully by the field `openTxs` and the `Tx` state when commit() or rollback().
     */
    private final MDBTx[] txs = new MDBTx[MAX_OPEN_TRANSACTIONS + 1];

    /**
     * Create a new transaction engine.
     *
     * @param db the database
     * @param store the store engine
     */
    public MDBTxEngine(Database db, MDBStoreEngine store) {
        this(db, store, new ObjectDataType());
    }

    public MDBTxEngine(Database db, MDBStoreEngine store, DataType<?> dataType) {
        this(db, store, new MetaType<>(null, null), dataType, 0);
    }

    /**
     * Create a new transaction engine.
     * @param db the database
     * @param store the store engine
     * @param metaDataType the data type for type registry map values
     * @param dataType default data type for map keys and values
     * @param timeoutMillis lock acquisition timeout in milliseconds, 0 means no wait
     */
    public MDBTxEngine(Database db, MDBStoreEngine store, MetaType<?> metaDataType, DataType<?> dataType,
                       int timeoutMillis) {
        this.db = db;
        this.storeEngine = store;
        this.mdbStore = store.getMdbStore();
        this.metaDataType = metaDataType;
        this.dataType = dataType;
        this.timeoutMillis = timeoutMillis;
        stateUpdater.set(this, OPEN);
        openTxsUpdater.set(this, new VersionedBitSet());
        committingTxsUpdater.set(this, new VersionedBitSet());
    }

    private void flipCommittingTransactionsBit(int transactionId, boolean committed) {
        boolean success;
        do {
            VersionedBitSet original = committingTxsUpdater.get(this);
            assert original.get(transactionId) != committed :
                    committed ? "Double commit" : "Mysterious bit's disappearance";
            VersionedBitSet result = new VersionedBitSet(original, transactionId);
            success = committingTxsUpdater.compareAndSet(this, original, result);
        } while(!success);
    }

    /**
     * Commit a transaction.
     *
     * @param t transaction to commit
     */
    void commit(MDBTx t) {
        int transactionId = t.getTransactionId();
        // This is an atomic action that causes all changes
        // made by this transaction, to be considered as "committed"
        flipCommittingTransactionsBit(transactionId, true);
        try {
            t.doCommit();
        } finally {
            flipCommittingTransactionsBit(transactionId, false);
        }
    }

    public DbException convertLmdbException(LmdbException e) {
        if (e instanceof Txn.ReadWriteRequiredException) {
            throw DbException.get(ErrorCode.WRITE_READ_ONLY_TRANSACTION, e, e.getMessage());
        } else if (e instanceof MDBStore.SavepointInvalidException) {
            throw DbException.get(ErrorCode.INVALID_TRANSACTION_STATE, e, e.getMessage());
        } else {
            return this.storeEngine.convertLmdbException(e);
        }
    }

    MDBMap<String, DataType<?>> openTypeRegistry(MDBSession session) {
        MDBMap.Builder<String, DataType<?>> builder = new MDBMap.Builder<String, DataType<?>>()
                .keyType(StringDataType.INSTANCE)
                .valueType(this.metaDataType);
        return session == null?
                this.mdbStore.openMap(TYPE_REGISTRY_NAME, builder):
                session.openMap(TYPE_REGISTRY_NAME, builder);
    }

    @Override
    public void init(RollbackListener ignore) {
        stateUpdater.compareAndSet(this, OPEN, READY);
    }

    @Override
    public boolean supportsAbortedTx() {
        return true;
    }

    @Override
    public boolean hasMap(String name) {
        return this.mdbStore.hasMap(name);
    }

    @Override
    public <K, V> MDBMap<K, V> openMap(String name, DataType<K> keyType, DataType<V> valueType) {
        MDBMap<String, DataType<?>>  typeRegistry = openTypeRegistry(null);
        return this.mdbStore.openMap(name, createTxMapBuilder(typeRegistry, keyType, valueType));
    }

    public <M extends MDBMap<K, V>, K, V> M openMap(String name, MDBMap.MapBuilder<M, K, V> builder) {
        return this.mdbStore.openMap(name, builder);
    }

    <K, V> TxMapBuilder<K, V> createTxMapBuilder(MDBMap<String, DataType<?>> typeRegistry,
                                                 DataType<K> keyType, DataType<V> valueType) {
        return new TxMapBuilder<K, V>(typeRegistry, this.dataType)
                .keyType(keyType)
                .valueType(valueType);
    }

    @Override
    public void setMaxTransactionId(int max) {
        DataUtils.checkArgument(max <= MAX_OPEN_TRANSACTIONS,
                "Concurrent transactions limit is too high: {0}", max);
        this.maxTransactionId = max;
    }

    /**
     * Begin a new transaction.
     *
     * @return the transaction
     */
    @Override
    public MDBTx begin() {
        return begin(false);
    }

    public MDBTx begin(boolean readOnly) {
        IsolationLevel isolationLevel = IsolationLevel.REPEATABLE_READ;
        return begin(RollbackListener.NONE, this.timeoutMillis, 0, isolationLevel, readOnly);
    }

    /**
     * Begin a new transaction.
     * @param listener to be notified in case of a rollback
     * @param timeoutMillis to wait for a blocking transaction
     * @param ownerId of the owner (Session?) to be reported by getBlockerId
     * @param isolationLevel of new transaction
     * @param readOnly of new transaction
     * @return the transaction
     */
     @Override
     public MDBTx begin(RollbackListener listener, int timeoutMillis, int ownerId,
                        IsolationLevel isolationLevel, boolean readOnly) {
         checkReady();
         int transactionId;
         long sequenceNo;
         boolean success;
         do {
             VersionedBitSet original = openTxsUpdater.get(this);
             transactionId = original.nextClearBit(1);
             assert !original.get(transactionId);
             if (transactionId > this.maxTransactionId) {
                 String m = "There are "+ (transactionId - 1) + " open transactions";
                 throw new LmdbException(m);
             }
             assert !original.get(transactionId);
             VersionedBitSet clone = new VersionedBitSet(original, transactionId);
             sequenceNo = clone.getVersion();
             success = openTxsUpdater.compareAndSet(this, original, clone);
         } while(!success);

         boolean failed = true;
         try {
             assert !committingTxsUpdater.get(this).get(transactionId);
             MDBSession mdbSession = this.mdbStore.openSession(ownerId, readOnly, timeoutMillis);
             MDBTx tx = new MDBTx(this, transactionId, sequenceNo, Tx.STATUS_OPEN,
                     timeoutMillis, isolationLevel, listener, mdbSession);

             assert this.txs[transactionId] == null;
             this.txs[transactionId] = tx;
             failed = false;

             return tx;
         } finally {
             if (failed) releaseTransactionSlot(transactionId);
         }
    }

    private void checkReady() {
         boolean ready = stateUpdater.compareAndSet(this, READY, READY);
         if (!ready && stateUpdater.get(this) > READY) {
             throw DbException.get(ErrorCode.DATABASE_IS_CLOSED);
         }
    }

    /**
     * Checks if transaction is completely closed - status set to CLOSED,
     * corresponding bit in open and committing bit sets cleared, transaction slot emptied.
     * That also means that all uncommitted entries from this transaction, has been re-written as committed.
     * @param transactionId to check
     * @return true if transaction is completely closed, false otherwise
     */
    boolean isTransactionClosed(int transactionId) {
        return transactionId == MDBTx.INVALID_TXID || !openTxsUpdater.get(this).get(transactionId);
    }

    private void rollbackTxs() {
        for (MDBTx tx: this.txs) {
            if (tx != null) {
                tx.rollback();
            }
        }
    }

    public void closeImmediately() {
        stateUpdater.set(this, CLOSED);
        rollbackTxs();
    }

    /**
     * Close the transaction engine.
     */
    @Override
    public void close() {
        int state;
        while ((state = stateUpdater.get(this)) <= READY) {
            if (stateUpdater.compareAndSet(this, state, CLOSING)) {
                stateUpdater.set(this, CLOSED);
            }
        }
    }

    /**
     * End this transaction. Change status to CLOSED and vacate transaction slot.
     *
     * @param t the transaction
     */
    void endTransaction(MDBTx t) {
        int txId = t.getTransactionId();
        assert !committingTxsUpdater.get(this).get(txId);
        try {
            t.doClose();
        } finally {
            releaseTransactionSlot(txId);
        }
    }

    void releaseTransactionSlot(int txId) {
        this.txs[txId] = null;
        boolean success;
        do {
            VersionedBitSet original = openTxsUpdater.get(this);
            assert original.get(txId);
            VersionedBitSet clone = new VersionedBitSet(original, txId);
            success = openTxsUpdater.compareAndSet(this, original, clone);
        } while(!success);
    }

    long setSavepoint() {
        return this.mdbStore.setSavepoint();
    }

    void rollbackToSavepoint(long savepointId) {
        try {
            this.mdbStore.rollbackToSavepoint(savepointId);
        } catch (MDBStore.SavepointInvalidException e) {
            String s = "savepoint#"+ e.getSavepointId();
            throw DbException.get(ErrorCode.SAVEPOINT_IS_INVALID_1, s);
        }
    }

    boolean hasChanges() {
        return this.mdbStore.isDirty();
    }

    <K, V> void removeMap(MDBMap<K, V> map) {
        this.mdbStore.removeMap(map);
    }

    void removeMap(String name) {
        this.mdbStore.removeMap(name);
    }

    public Set<String> getMapNames() {
        return this.mdbStore.getMapNames();
    }

    static final class TxMapBuilder<K,V> extends MDBMap.Builder<K,V> {

        final MDBMap<String, DataType<?>> typeRegistry;
        @SuppressWarnings("rawtypes")
        private final DataType defaultDataType;

        TxMapBuilder(MDBMap<String, DataType<?>> typeRegistry, DataType<?> defaultDataType) {
            this.typeRegistry = typeRegistry;
            this.defaultDataType = defaultDataType;
        }

        @Override
        public TxMapBuilder<K,V> keyType(DataType<? super K> dataType) {
            super.keyType(dataType);
            return this;
        }

        @Override
        public TxMapBuilder<K, V> valueType(DataType<? super V> dataType) {
            super.valueType(dataType);
            return this;
        }

        private void registerDataType(DataType<?> dataType) {
            String key = getDataTypeRegistrationKey(dataType);
            this.typeRegistry.putIfAbsent(key, dataType);
        }

        static String getDataTypeRegistrationKey(DataType<?> dataType) {
            return Integer.toHexString(Objects.hashCode(dataType));
        }

        @SuppressWarnings("unchecked")
        @Override
        public MDBMap.DefaultMap<K,V> create(MDBStore store, Map<String, Object> config) {
            DataType<K> keyType = getKeyType();
            if (keyType == null) {
                String keyTypeKey = (String) config.remove("key");
                if (keyTypeKey != null) {
                    keyType = (DataType<K>)typeRegistry.get(keyTypeKey);
                    if (keyType == null) {
                        String m = "Data type with hash "+ keyTypeKey + " can not be found";
                        throw new LmdbException(m);
                    }
                    setKeyType(keyType);
                }
            } else {
                registerDataType(keyType);
            }

            DataType<V> valueType = getValueType();
            if (valueType == null) {
                String valueTypeKey = (String) config.remove("val");
                if (valueTypeKey != null) {
                    valueType = (DataType<V>)typeRegistry.get(valueTypeKey);
                    if (valueType == null) {
                        String m = "Data type with hash "+ valueTypeKey + " can not be found";
                        throw new LmdbException(m);
                    }
                    setValueType(valueType);
                }
            } else {
                registerDataType(valueType);
            }

            if (getKeyType() == null) {
                setKeyType(defaultDataType);
                registerDataType(getKeyType());
            }
            if (getValueType() == null) {
                setValueType(defaultDataType);
                registerDataType(getValueType());
            }

            config.put("store", store);
            config.put("key", getKeyType());
            config.put("val", getValueType());
            return create(config);
        }

        @Override
        protected MDBMap.DefaultMap<K,V> create(Map<String,Object> config) {
            if ("rtree".equals(config.get("type"))) {
                throw new UnsupportedOperationException();
            }
            return new TMVMap<>(config, getKeyType(), getValueType());
        }

        private static final class TMVMap<K,V> extends MDBMap.DefaultMap<K,V> {
            private final String type;

            TMVMap(Map<String, Object> config, DataType<K> keyType, DataType<V> valueType) {
                super(config, keyType, valueType);
                type = (String)config.get("type");
            }

            private TMVMap(DefaultMap<K, V> source) {
                super(source);
                type = source.getType();
            }

            @Override
            protected MDBMap<K, V> cloneIt() {
                return new TMVMap<>(this);
            }

            @Override
            public String getType() {
                return type;
            }

            @Override
            protected String asString(String name) {
                StringBuilder buff = new StringBuilder();
                buff.append(super.asString(name));
                DataUtils.appendMap(buff, "key", getDataTypeRegistrationKey(getKeyType()));
                DataUtils.appendMap(buff, "val", getDataTypeRegistrationKey(getValueType()));
                return buff.toString();
            }
        }
    }

}
