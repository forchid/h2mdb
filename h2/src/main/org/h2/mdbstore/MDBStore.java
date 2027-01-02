/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.mdbstore;

import org.h2.engine.Constants;
import org.h2.mvstore.WriteBuffer;
import org.h2.mvstore.type.*;
import org.h2.store.fs.FilePath;
import org.h2.store.fs.FileUtils;
import org.h2.util.IOUtils;
import org.h2.util.Utils;
import org.lmdbjava.*;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import static java.nio.file.StandardOpenOption.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * The MDB store that holds a LMDB env, supports Dbi(map) ops and txn management.
 */
public class MDBStore implements AutoCloseable {

    /**
     * Store is open.
     */
    private static final int STATE_OPEN = 0;

    /**
     * Store is about to close now, but is still operational.
     * Outstanding store operation by background writer or other thread may be in progress.
     * New updates must not be initiated, unless they are part of a closing procedure itself.
     */
    private static final int STATE_STOPPING = 1;

    /**
     * Store is closed.
     */
    private static final int STATE_CLOSED = 2;

    private static final String MAP_STATE_NAME = "*";

    private static final AtomicLongFieldUpdater<MDBStore> nextSavepointUpdater
            = AtomicLongFieldUpdater.newUpdater(MDBStore.class, "nextSavepoint");

    private static final AtomicLongFieldUpdater<MDBStore> txCounterUpdater
            = AtomicLongFieldUpdater.newUpdater(MDBStore.class, "txCounter");

    private static final AtomicReferenceFieldUpdater<MDBStore, Thread> closingThreadUpdater
            = AtomicReferenceFieldUpdater.newUpdater(MDBStore.class, Thread.class, "closingThread");

    private volatile int state = STATE_OPEN;
    private volatile boolean closingPanic;
    private volatile Thread closingThread;

    private final String fileName;
    private final File memFile;
    private FileChannel lockChan;
    private FileLock fileLock;
    private final Env<?> env;
    private final Class<?> bufferClass;
    // stateMap: map name -> version 1B + state data (big-endian order)
    private final MDBMap<String, byte[]> mapStates;

    // Txn states.
    final ThreadLocal<LocalTxn> localTxn = new ThreadLocal<>();
    private volatile long nextSavepoint;
    private volatile long txCounter;
    private final Semaphore openMapSem = new Semaphore(1);
    private volatile Thread openMapThread;
    private final long lockTimeout;
    private final ConcurrentMap<String, MDBMap<?, ?>> sharedMaps = new ConcurrentHashMap<>();

    // The read or write executor for MDBSession.
    private final Executor readExecutor;
    private final ExecutorService writeExecutor;
    final WriteSemaphore writeSem = new WriteSemaphore();

    MDBStore(Builder builder) {
        this.fileName = builder.fileName;

        if (this.fileName == null) {
            try {
                String p = FileUtils.createTempFile("mem", ".mdb", true);
                this.memFile = new File(p);
                this.memFile.deleteOnExit();
            } catch (IOException e) {
                throw new LmdbException("Failed to create the MDBStore file", e);
            }
        } else {
            String lockName = this.fileName + Constants.SUFFIX_MDB_LOCK_FILE;
            Path lockPath = new File(lockName).toPath();
            this.memFile = null;
            boolean failed = true;
            try {
                if (builder.readOnly) {
                    this.lockChan = FileChannel.open(lockPath, READ);
                    this.fileLock = this.lockChan.tryLock(0L, Long.MAX_VALUE, true);
                } else {
                    File lockDir = lockPath.getParent().toFile();
                    if (!lockDir.isDirectory() && !lockDir.mkdirs()) {
                        throw new LmdbException("Failed to create MDBStore filelock directory");
                    }
                    this.lockChan = FileChannel.open(lockPath, READ, WRITE, CREATE);
                    this.fileLock = this.lockChan.tryLock();
                }
                if (this.fileLock == null) {
                    String m = "Failed to acquired filelock that held by another process";
                    throw new FileLockedException(m);
                }
                failed = false;
            } catch (IOException e) {
                throw new LmdbException("Failed to acquired filelock for IO error", e);
            } catch (OverlappingFileLockException e) {
                String m = "Failed to acquired filelock that held by another thread";
                throw new FileLockedException(m, e);
            } finally {
                if (failed) cleanup();
            }
        }

        boolean failed = true;
        try {
            this.readExecutor = Runnable::run;
            File f = this.fileName == null? this.memFile: new File(this.fileName);
            int coreSize = 1;
            this.writeExecutor = new ThreadPoolExecutor(coreSize, coreSize, Long.MAX_VALUE, TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(8), new MDBThreadFactory(f.getName() + "-writer-"));
            failed = false;
        } finally {
            if (failed) cleanup();
        }

        this.lockTimeout = builder.lockTimeout;
        try {
            failed = true;
            this.bufferClass = getBufferClass(builder.bufferProxy);
            Env.Builder<?> eb = Env.builder(builder.bufferProxy)
                    .mapSize(builder.mapSize)
                    .maxDbs(builder.maxDbs)
                    .maxReaders(builder.maxReaders);
            File file = this.fileName == null ?
                    this.memFile : new File(this.fileName);
            List<EnvFlags> envFlags = new ArrayList<>(4);
            envFlags.add(EnvFlags.MDB_NOSUBDIR);
            envFlags.add(EnvFlags.MDB_NOTLS);
            if (builder.readOnly) {
                envFlags.add(EnvFlags.MDB_RDONLY_ENV);
            }
            if (builder.noSync || !isPersistent()) {
                envFlags.add(EnvFlags.MDB_NOSYNC);
            }
            this.env = eb.flags(envFlags.toArray(new EnvFlags[0]))
                    .open(file.toPath());
            failed = false;
        } finally {
            if (failed) cleanup();
        }

        try {
            failed = true;
            // Recycle partial compaction space.
            removeTempFile();
            // Recycle stale readers' space.
            this.env.readerCheck();
            this.mapStates = openMapStates();
            commit();

            failed = false;
        } finally {
            if (failed) {
                try {
                    rollback();
                } finally {
                    cleanup();
                }
            }
        }
    }

    private void cleanup() {
        if (this.env != null) {
            this.env.close();
        }

        try {
            try {
                if (this.readExecutor instanceof ExecutorService) {
                    ((ExecutorService)this.readExecutor).shutdown();
                }
                if (this.writeExecutor != null) {
                    this.writeExecutor.shutdown();
                }
            } finally {
                FileLock lock = this.fileLock;
                if (lock != null) {
                    try {
                        lock.release();
                        this.fileLock = null;
                    } catch (IOException ignore) {}
                }
            }
        } finally {
            IOUtils.closeSilently(this.lockChan);
            this.lockChan = null;
        }
    }

    private MDBMap<String, byte[]> openMapStates() {
        MDBMap.Builder<String, byte[]> builder = new MDBMap.Builder<String, byte[]>()
                .keyType(StringDataType.INSTANCE)
                .valueType(ByteArrayDataType.INSTANCE);
        return openMap(MAP_STATE_NAME, builder, true);
    }

    Class<?> getBufferClass() {
        return this.bufferClass;
    }

    public boolean isReadOnly() {
        return this.env.isReadOnly();
    }

    /**
     * Prepare map removal from the store. It's still held in maps, so actual removal is delayed
     * until all of its usages (iterators etc.) are completed.
     *
     * @param map the map to remove
     */
    public void removeMap(MDBMap<?, ?> map) {
        checkNotClosed();
        if (!map.isDeleted()) {
            map.drop(true);
            this.mapStates.remove(map.getName());
        }
    }

    /**
     * Remove map by name.
     *
     * @param name the map name
     */
    public void removeMap(String name) {
        checkNotClosed();
        MDBMap<?, ?> map = getMap(name);
        if (map == null && hasMap(name)) {
            MDBMap.Builder<?, ?> b = MDBMap.createGenericMapBuilder();
            map = openMap(name, b);
        }
        if (map != null) {
            removeMap(map);
        }
    }

    private boolean isOpenOrStopping() {
        return state <= STATE_STOPPING;
    }

    private void checkOpen() {
        if (!isOpen()) {
            throw new NotOpenException();
        }
    }

    void checkNotClosed() {
        if (!isOpenOrStopping()) {
            throw new Env.AlreadyClosedException();
        }
    }

    /**
     * Acquire the current thread-bound txn.
     *
     * @return the current thread-bound txn if one existing,
     * otherwise a new txn.
     */
    Txn<?> currentTxn() {
        return localTxn().curr.txn;
    }

    WriteBuffer localBuffer() {
        return localTxn().buffer();
    }

    LocalTxn localTxn() {
        LocalTxn local = this.localTxn.get();
        if (local == null) {
            begin();
            local = this.localTxn.get();
        }
        return local;
    }

    /**
     * Execute a new read-only thread-bound transaction.
     *
     * @param tx the transaction
     */
    public void executeRead(Runnable tx) {
        execute(tx, true);
    }

    /**
     * Execute a new read-write thread-bound transaction.
     *
     * @param tx the transaction
     */
    public void executeWrite(Runnable tx) {
        execute(tx, false);
    }

    /**
     * Execute a new thread-bound transaction.
     *
     * @param tx the transaction
     * @param readOnly the readonly flag
     */
    public void execute(Runnable tx, boolean readOnly) {
        begin(readOnly);
        boolean failed = true;
        try {
            tx.run();
            commit();
            failed = false;
        } finally {
            if (failed) rollback();
        }
    }

    /**
     * Execute a new read-only thread-bound transaction.
     *
     * @param tx the transaction
     * @return the execution result
     * @param <T> the execution result type
     */
    public <T> T executeRead(Supplier<T> tx) {
        return execute(tx, true);
    }

    /**
     * Execute a new read-write thread-bound transaction.
     *
     * @param tx the transaction
     * @return the execution result
     * @param <T> the execution result type
     */
    public <T> T executeWrite(Supplier<T> tx) {
        return execute(tx, false);
    }

    /**
     * Execute a new thread-bound transaction.
     *
     * @param tx the transaction
     * @param readOnly the readonly flag
     * @return the execution result
     * @param <T> the execution result type
     */
    public <T> T execute(Supplier<T> tx, boolean readOnly) {
        begin(readOnly);
        boolean failed = true;
        try {
            T v = tx.get();
            commit();
            failed = false;
            return v;
        } finally {
            if (failed) rollback();
        }
    }

    /**
     * Start a new read-only thread-bound transaction.
     */
    public void beginRead() {
        begin(true);
    }

    /**
     * Start a new read-write thread-bound transaction.
     */
    public void beginWrite() {
        begin(false);
    }

    /**
     * Start a new thread-bound transaction, commit the old transaction if it's existing.
     * The txn is read-only if the store readonly, otherwise read-write.
     *
     */
    public void begin() {
        begin(isReadOnly());
    }

    /**
     * Start a new thread-bound transaction, commit the old transaction if it's existing.
     *
     * @param readOnly the readonly flag
     * @throws UnsupportedOperationException if start a write transaction
     * in virtual thread (use {@link #openSession(boolean)} instead)
     */
    public void begin(boolean readOnly) throws UnsupportedOperationException {
        if (!readOnly && Utils.isVirtualThread()) {
            String s = "Start a write transaction in virtual thread (use openSession() instead)";
            throw new UnsupportedOperationException(s);
        }

        LocalTxn local = this.localTxn.get();
        if (local != null) {
            commit();
        }

        // Support single writer and waiting timeout
        if (!readOnly) {
            checkOpen();
            this.writeSem.acquire(Thread.currentThread(), this.lockTimeout);
        }

        Txn<?> tx = null;
        boolean failed = true;
        try {
            txCounterUpdater.getAndIncrement(this);
            checkOpen();
            if (readOnly) tx = this.env.txnRead();
            else tx = this.env.txnWrite();
            long id = nextSavepointUpdater.getAndIncrement(this);
            this.localTxn.set(new LocalTxn(id, tx));
            failed = false;
        } finally {
            if (failed) {
                try {
                    if (tx != null) tx.close();
                } finally {
                    finishTx(readOnly);
                }
            }
        }
    }

    /**
     * Set a new thread-bound savepoint. The ability of read or write decided by its parent's.
     *
     * @return the savepoint id
     */
    public long setSavepoint() {
        checkOpen();
        Savepoint sp = doSetSavepoint(this.env);
        this.localTxn.get().setSavepoint(sp);
        return sp.id;
    }

    /**
     * Rollback to the specified savepoint.
     *
     * @param savepointId the savepoint id to rollback
     * @throws org.h2.mdbstore.MDBStore.SavepointInvalidException
     *  if the savepointId not found.
     */
    public void rollbackToSavepoint(long savepointId) {
        checkNotClosed();
        LocalTxn local = this.localTxn.get();
        Savepoint curr = local.curr, leaf = curr;

        while (curr.txn != local.root) {
            if (curr.id == savepointId) {
                local.curr = curr.parent;
                curr.parent = null;
                // Do rollback ..
                do {
                    try {
                        leaf.abort();
                    } finally {
                        leaf.close();
                    }
                    leaf = leaf.parent;
                } while (leaf != null);
                // ok.
                return;
            }

            if (curr.id < savepointId) {
                break;
            }
            curr = curr.parent;
        }

        throw new SavepointInvalidException(savepointId);
    }

    private <B> Savepoint doSetSavepoint(Env<B> env) {
        @SuppressWarnings("unchecked")
        Txn<B> parent = (Txn<B>)currentTxn();
        Txn<B> child;
        if (parent.isReadOnly()) {
            throw new Txn.ReadWriteRequiredException();
        } else {
            child = env.txn(parent);
        }
        boolean failed = true;
        try {
            long id = nextSavepointUpdater.getAndIncrement(this);
            Savepoint sp = new Savepoint(id, child);
            failed = false;
            return sp;
        } finally {
            if (failed) child.close();
        }
    }

    /**
     * Commit the thread-bound transaction, ignore if no an active txn.
     */
    public void commit() {
        LocalTxn local = this.localTxn.get();
        if (local == null) {
            return;
        }

        Iterator<Map.Entry<String, MDBMap<?, ?>>> mapIterator = null;
        if (!local.maps.isEmpty()) {
            // Note that here can't clear the volatile map for its
            // content cross txn.
            mapIterator = local.maps.entrySet().iterator();
        }
        Txn<?> tx = local.root;
        tx.commit();

        boolean readOnly = tx.isReadOnly();
        try {
            tx.close();
            boolean isWriteThread = this.writeSem.isWriteThread();
            while (mapIterator != null && mapIterator.hasNext()) {
                Map.Entry<String, MDBMap<?, ?>> item = mapIterator.next();
                String name = item.getKey();
                MDBMap<?, ?> map = item.getValue();
                if (map.isDeleting()) {
                    // Remove it, because its types may be different when next opening.
                    // Here only the read-write txn reached.
                    if (isWriteThread) {
                        this.sharedMaps.remove(name);
                        map.setDeleted();
                    }
                } else if (!map.isLocal()) {
                    // An opening map(include volatile new map) into shared.
                    this.sharedMaps.put(name, map);
                }
                if (isWriteThread) {
                    map.cleanDirty();
                }
                mapIterator.remove();
            }
        } finally {
            finishTx(readOnly);
        }
    }

    /**
     * Rollback the thread-bound transaction, ignore if no an active txn.
     */
    public void rollback() {
        LocalTxn local = this.localTxn.get();
        if (local == null) {
            return;
        }

        Txn<?> tx = local.root;
        boolean readOnly = tx.isReadOnly();
        try {
            try {
                tx.close();
            } finally {
                if (!local.maps.isEmpty()) {
                    Iterator<Map.Entry<String, MDBMap<?, ?>>> mapIterator;
                    mapIterator = local.maps.entrySet().iterator();
                    boolean isWriteThread = this.writeSem.isWriteThread();
                    while (mapIterator.hasNext()) {
                        Map.Entry<String, MDBMap<?, ?>> item = mapIterator.next();
                        MDBMap<?, ?> map = item.getValue();
                        if (isWriteThread) {
                            map.rollbackState();
                        }
                        mapIterator.remove();
                    }
                }
            }
        } finally {
            finishTx(readOnly);
        }
    }

    private void finishTx(boolean readOnly) {
        LocalTxn local = this.localTxn.get();
        if (local != null) {
            if (local.openSem != null) {
                this.openMapThread = null;
                local.openSem.release();
                local.openSem = null;
            }
            this.localTxn.remove();
        }
        long n = txCounterUpdater.decrementAndGet(this);
        try {
            if (!readOnly) {
                this.writeSem.release(Thread.currentThread());
            }
        } finally {
            Thread closer = closingThreadUpdater.get(this);
            if (closer != null && n == 0) {
                LockSupport.unpark(closer);
            }
        }
    }

    public long size() {
        if (isPersistent()) {
            return FileUtils.size(this.fileName);
        } else {
            return 0;
        }
    }

    /**
     * Get map by its name.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name map name
     * @return Map
     */
    @SuppressWarnings("unchecked")
    public <K, V> MDBMap<K,V> getMap(String name) {
        checkNotClosed();
        MDBMap<K, V> map = (MDBMap<K, V>)getLocalMap(name);
        if (map != null) {
            return map.isDeleting()? null: map /* a new */;
        } else {
            return (MDBMap<K, V>) this.sharedMaps.get(name);
        }
    }

    /**
     * Open a map with the default settings. The map is automatically create if
     * it does not yet exist. If a map with this name is already open, this map
     * is returned.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name the name of the map
     * @return the map
     */
    public <K, V> MDBMap<K, V> openMap(String name) {
        return openMap(name, new MDBMap.Builder<>());
    }

    public boolean hasMap(String name) {
        checkNotClosed();
        MDBMap<?, ?> map = getLocalMap(name);
        if (map != null && map.isNormal()) {
            return true;
        }

        map = this.sharedMaps.get(name);
        if (map != null && map.isNormal()) {
            return true;
        }

        return this.mapStates.containsKey(name);
    }

    private MDBMap<?, ?> getLocalMap(String name) {
        LocalTxn local = this.localTxn.get();
        if (local == null) return null;
        else return local.maps.get(name);
    }

    /**
     * Open a map with the given builder. The map is automatically create if it
     * does not yet exist. If a map with this name is already open, this map is
     * returned.
     *
     * @param <M> the map type
     * @param <K> the key type
     * @param <V> the value type
     * @param name the name of the map
     * @param builder the map builder
     * @return the map
     * @throws Dbi.KeyNotFoundException if the named map not found in a readonly txn.
     */
    public <M extends MDBMap<K, V>, K, V> M openMap(String name, MDBMap.MapBuilder<M, K, V> builder) {
        return openMap(name, builder, false);
    }

    @SuppressWarnings("unchecked")
    private <M extends MDBMap<K, V>, K, V> M openMap(String name, MDBMap.MapBuilder<M, K, V> builder,
                                                     boolean internal) {
        Objects.requireNonNull(name, "map name is null");
        if (!internal && isStateMap(name)) {
            throw new IllegalArgumentException("map name not allowed: "+ name);
        }

        M map = (M)getMap(name);
        if (map == null) {
            map = doOpenMap(name, builder, internal, this.env);
        }
        assert builder.getKeyType() == null
                || map.getKeyType().getClass().equals(builder.getKeyType().getClass());
        assert builder.getValueType() == null
                || map.getValueType().getClass().equals(builder.getValueType().getClass());
        return map;
    }

    private <M extends MDBMap<K, V>, K, V, B> M doOpenMap(String name, MDBMap.MapBuilder<M, K, V> builder,
                                                       boolean internal, Env<B> env) {
        Map<String, Object> c = new HashMap<>();
        c.put("name", name);

        DataTypeWrapper<K> keyTypeWrapper;
        Comparator<B> comparator, cmp = builder.getComparator(env);
        if (cmp == null) {
            keyTypeWrapper = new DataTypeWrapper<>();
            comparator = (a, b) -> {
                DataType<K> keyType = keyTypeWrapper.dataType;
                K ka = keyType.read(MDBMap.buffer(a).slice());
                K kb = keyType.read(MDBMap.buffer(b).slice());
                return keyType.compare(ka, kb);
            };
        } else {
            comparator = cmp;
            keyTypeWrapper = null;
        }

        @SuppressWarnings("unchecked")
        Txn<B> tx = (Txn<B>)currentTxn();
        @SuppressWarnings("unchecked")
        M map = (M)getMap(name); // Check again: a thread might open one.
        if (map == null) {
            LocalTxn local = localTxn.get();
            Semaphore sem = null;
            try {
                if (local.openSem == null) {
                    if (this.openMapThread == Thread.currentThread()) {
                        // Multi-sessions try to open a new map in the same thread.
                        String t = Thread.currentThread().getName();
                        String s = "The transaction tries to acquire the open map lock that " +
                                "acquired by another transaction in the same thread " + t;
                        throw new StoreDeadlockException(s);
                    }
                    sem = this.openMapSem;
                    long timeout = this.lockTimeout;
                    if (timeout <= 0) {
                        sem.acquire();
                    } else if (!sem.tryAcquire(timeout, TimeUnit.MILLISECONDS)) {
                        throw new LockTimeoutException("Opening map timeout");
                    }
                }
                // ok.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StoreInterruptedException("Opening map interrupted", e);
            }

            boolean failed = true, isShared = true, readOnly = tx.isReadOnly();
            try {
                @SuppressWarnings("unchecked")
                M m = (M)getMap(name); // Check again!
                if (m == null) {
                    DbiBuilder.Stage3<B> stage3 = env.dbiBuilder()
                            .name(name)
                            .callbackComparator((dbiFlagSet) -> comparator)
                            .txn(tx);
                    if (!readOnly) {
                        stage3.flags(DbiFlags.MDB_CREATE);
                    }
                    Dbi<B> dbi = stage3.open();
                    c.put("dbi", dbi);
                    if (!internal) {
                        ByteBuffer kvKeyBuffer = getMapKeyValueRegistrationKeys(name);
                        Integer keyRegKey = null, valRegKey = null;
                        if (kvKeyBuffer == null) {
                            DataType<K> keyType = builder.getKeyType();
                            if (keyType != null) keyRegKey = keyType.hashCode();
                            DataType<V> valueType = builder.getValueType();
                            if (valueType != null) valRegKey = valueType.hashCode();
                        } else {
                            keyRegKey = kvKeyBuffer.getInt();
                            valRegKey = kvKeyBuffer.getInt();
                        }
                        c.put("key", keyRegKey);
                        c.put("val", valRegKey);
                    }
                    map = builder.create(this, c);
                    if (keyTypeWrapper != null) {
                        keyTypeWrapper.dataType = map.getKeyType();
                    }
                    // Now caching the map in local, and put it into shared after tx commited,
                    // remove it from local if the tx rollback, also remove it if it's dummy.
                    if (!internal) local.maps.put(name, map);
                    isShared = false;
                } else {
                    map = m;
                }
                failed = false;
            } finally {
                if (failed || isShared) {
                    if (sem != null) {
                        sem.release();
                        sem = null;
                    }
                }
            }

            if (sem != null) {
                local.openSem = sem;
                if (local.root.isReadOnly()) {
                    this.openMapThread = Thread.currentThread();
                } else {
                    this.openMapThread = this.writeSem.getHoldThread();
                }
            }
            if (!isShared && !internal) {
                byte[] state = this.mapStates.get(name);
                if (state == null) {
                    // A new or deleted map.
                    byte[] initState = StateMapFormat.DEFAULT.getInitState(map);
                    this.mapStates.put(name, initState);
                } else {
                    int stateFlags = getStateMapFormat(state).getMapStateFlags(state);
                    map.setStateFlags(stateFlags);
                    if (map.isVolatile()) {
                        if (readOnly) {
                            map.setLocal(!map.isEmpty());
                        } else {
                            map.clear();
                        }
                    }
                }
            }
        }

        return map;
    }

    private static StateMapFormat getStateMapFormat(byte[] state) {
        int v = state[0] & 0xff;
        if (v == StateMapFormat.V1.getVersion()) {
            return StateMapFormat.V1;
        } else {
            String s = "Unknown MDBMap state format version "+ v;
            throw new IllegalStateException(s);
        }
    }

    interface StateMapFormat {

        StateMapFormat V1 = new StateMapFormatV1();

        StateMapFormat DEFAULT = V1;

        int getVersion();

        <K, V> byte[] getInitState(MDBMap<K, V> map);

        default ByteBuffer getMapStateBuffer(byte[] state) {
            return ByteBuffer.wrap(state).order(ByteOrder.BIG_ENDIAN);
        }

        int getMapStateFlags(byte[] state);
        void setMapStateFlags(byte[] state, int stateFlags);

        byte[] setMapSize(byte[] state, long size);
        long getMapSize(byte[] state);

        ByteBuffer getMapKeyValueRegistrationKeys(byte[] state);

    }

    /**
     * The format: version 1B + state flags 1B + keyType hash 4B + valueType hash 4B + map size 8B.
     */
    private static class StateMapFormatV1 implements StateMapFormat {

        @Override
        public int getVersion() {
            return 0x01;
        }

        @Override
        public <K, V> byte[] getInitState(MDBMap<K, V> map) {
            byte[] state = new byte[18];
            return getMapStateBuffer(state)
                    .put((byte)getVersion())
                    .put((byte)0)
                    .putInt(map.getKeyType().hashCode())
                    .putInt(map.getValueType().hashCode())
                    .putLong(0L)
                    .array();
        }

        @Override
        public int getMapStateFlags(byte[] state) {
            return state[1] & 0xff;
        }

        @Override
        public void setMapStateFlags(byte[] state, int stateFlags) {
            state[1] = (byte)stateFlags;
        }

        @Override
        public byte[] setMapSize(byte[] state, long size) {
            return getMapStateBuffer(state).putLong(10, size).array();
        }

        @Override
        public long getMapSize(byte[] state) {
            return getMapStateBuffer(state).getLong(10);
        }

        @Override
        public ByteBuffer getMapKeyValueRegistrationKeys(byte[] state) {
            return getMapStateBuffer(state).position(2).slice();
        }

    }

    <K, V> void saveMapStateFlags(MDBMap<K,V> map, int stateFlags) {
        byte[] state = loadState(map);
        getStateMapFormat(state).setMapStateFlags(state, stateFlags);
        saveState(map, state);
    }

    <K, V> long loadMapSize(MDBMap<K,V> map) {
        byte[] state = loadState(map);
        return getStateMapFormat(state).getMapSize(state);
    }

    <K, V> void incMapSize(MDBMap<K,V> map, long delta) {
        byte[] oldState = loadState(map);
        StateMapFormat f = getStateMapFormat(oldState);
        long size = 0L;
        if (delta != Long.MIN_VALUE) {
            size = f.getMapSize(oldState) + delta;
        }
        if (size < 0L) {
            throw new MDBMap.SizeExceededException(map.getName(), size);
        }
        byte[] newState = f.setMapSize(oldState, size);
        saveState(map, newState);
    }

    private ByteBuffer getMapKeyValueRegistrationKeys(String mapName) {
        byte[] state = this.mapStates.get(mapName);
        if (state == null) {
            return null;
        } else {
            return getStateMapFormat(state).getMapKeyValueRegistrationKeys(state);
        }
    }

    private <K, V> void saveState(MDBMap<K,V> map, byte[] newState) {
        String mapName = map.getName();
        if (isStateMap(mapName)) {
            throw new IllegalArgumentException("MDBStore state map");
        }
        if (newState == null) {
            throw new NullPointerException("MDBMap newState");
        }
        this.mapStates.put(mapName, newState);
    }

    private <K, V> byte[] loadState(MDBMap<K,V> map) {
        String mapName = map.getName();
        if (isStateMap(mapName)) {
            throw new IllegalArgumentException("MDBStore state map");
        }
        return this.mapStates.get(mapName);
    }

    boolean isStateMap(String name) {
        return MAP_STATE_NAME.equals(name);
    }

    /**
     * Open a session to this MDBStore for supporting multi-thread, cross-thread or virtual thread.
     * @param ownerId the session owner id
     * @param readOnly the read-only flag
     * @param lockTimeout the lock timeout(ms). if it's 0, then using the {@link MDBStore}'s timeout.
     *                    It is only applied to a write transaction.
     * @return a new session
     */
    public MDBSession openSession(Object ownerId, boolean readOnly, long lockTimeout) {
        checkOpen();
        if (lockTimeout == 0) {
            lockTimeout = this.lockTimeout;
        }
        MDBSession session;
        if (readOnly) {
            session = new MDBSession(this, ownerId, true, lockTimeout, this.readExecutor);
        } else {
            session = new MDBSession(this, ownerId,false, lockTimeout, this.writeExecutor);
        }
        return session;
    }

    public MDBSession openSession(boolean readOnly, long lockTimeout) {
        return openSession(null, readOnly, lockTimeout);
    }

    public MDBSession openSession(boolean readOnly) {
        return openSession(null, readOnly, 0);
    }

    /**
     * Open a session to this MDBStore for supporting multi-thread, cross-thread or virtual thread.
     * The read or write ability of the session is decided by this instance of {@link MDBStore}.
     *
     * @return a new session
     */
    public MDBSession openSession() {
        return openSession(null, isReadOnly(), 0);
    }

    <K, V> void markDirty(MDBMap<K,V> map, boolean cacheMap) {
        LocalTxn local = this.localTxn.get();
        if (cacheMap) local.maps.put(map.getName(), map);
        local.curr.markDirty();
    }

    /**
     * Check the current txn whether is dirty or not.
     *
     * @return true if current txn is dirty.
     */
    public boolean isDirty() {
        checkOpen();
        LocalTxn local = this.localTxn.get();
        if (local == null) return false;
        Savepoint curr = local.curr;

        while (curr != null) {
            if (curr.dirty) return true;
            else curr = curr.parent;
        }

        return false;
    }

    /**
     * Get the set of all map names.
     *
     * @return the set of names
     */
    public Set<String> getMapNames() {
        HashSet<String> set = new HashSet<>();
        checkNotClosed();
        try (MDBKeyCursor<String> it = this.mapStates.keyIterator()) {
            while (it.hasNext()) {
                set.add(it.next());
            }
            return set;
        }
    }

    public void backup(ZipOutputStream out) throws IOException {
        String p = this.fileName;
        String f = FilePath.get(p).toRealPath().getName();
        f = correctFileName(f);
        out.putNextEntry(new ZipEntry(f));
        try (InputStream in = new FileInputStream(p)) {
            IOUtils.copy(in, out);
        }
        out.closeEntry();
    }

    /**
     * Fix the file name, replacing backslash with slash.
     *
     * @param f the file name
     * @return the corrected file name
     */
    public static String correctFileName(String f) {
        f = f.replace('\\', '/');
        if (f.startsWith("/")) {
            f = f.substring(1);
        }
        return f;
    }

    public String getFileName() {
        String p = this.fileName;
        return p == null? this.memFile.getAbsolutePath(): p;
    }

    private static class DataTypeWrapper<K> {
        DataType<K> dataType;
    }

    /**
     * Indicates whether this MDBStore is backed by persistent store,
     * and therefore it's data will survive this store closure
     * (but not necessary process termination in case of in-memory store).
     * @return true if persistent
     */
    public boolean isPersistent() {
        return (this.fileName != null);
    }

    boolean isOpen() {
        return this.state == STATE_OPEN;
    }

    public boolean isClosed() {
        return isClosed(false);
    }

    /**
     * Determine that store is closed, or wait for it to be closed
     * (by other thread) if closing is true, the current thread not interrupted
     * and the closer thread not panic.
     *
     * @param closing will close the store.
     *
     * @return true if store is closed, false otherwise
     */
    public boolean isClosed(boolean closing) {
        if (!closing) {
            return this.state == STATE_CLOSED;
        }
        if (isOpen()) {
            return false;
        }

        Thread clo = closingThreadUpdater.get(this);
        Thread cur = Thread.currentThread();
        if (clo != cur) {
            long nanos = 100_000_000L;
            while (this.state != STATE_CLOSED) {
                if (this.closingPanic && closingThreadUpdater.compareAndSet(this, clo, null)) {
                    return this.state == STATE_CLOSED;
                }
                LockSupport.parkNanos(this, nanos);
                if (cur.isInterrupted()) {
                    return this.state == STATE_CLOSED;
                }
                if (++nanos > 1_000_000_000L) {
                    nanos = 100_000_000L;
                }
            }
        }
        return true;
    }

    /**
     * Open a store in exclusive mode. For a file-based store, the parent
     * directory must already exist.
     *
     * @param fileName the file name (null for temporary)
     * @return the store
     */
    public static MDBStore open(String fileName) {
        return new MDBStore(new Builder().fileName(fileName));
    }

    public static MDBStore openRead() {
        return openRead(null);
    }

    public static MDBStore openRead(String fileName) {
        return new MDBStore(new Builder().fileName(fileName).readOnly());
    }

    /**
     * Open a temporary store.
     * @return the store
     */
    public static MDBStore open() {
        return open(null);
    }

    /**
     * Force all stored changes to be written to the storage.
     * It usually doesn't need. Only need to do this when enabling
     * {@link Builder#noSync()}.
     *
     */
    public void sync() {
        checkNotClosed();
        this.env.sync(true);
    }

    /**
     * Close the file and the store, must wait all txn finished.
     * Rollback the active txn if it's in the current thread.
     */
    @Override
    public void close() {
        closeStore(true, 0);
    }

    /**
     * Close the store. Pending changes are persisted. Rollback the active txn
     * if it's in the current thread.
     *
     * <p>
     *     Note: only no compaction and full compaction supported currently.
     *     It's also full compaction if allowedCompactionTime > 0.
     *
     * @param allowedCompactionTime time (in milliseconds) allotted for file
     *                              compaction activity, 0 means no compaction,
     *                              -1 means unlimited time (full compaction)
     */
    public void close(int allowedCompactionTime) {
        closeStore(true, allowedCompactionTime);
    }

    /**
     * Close the file and the store, without writing anything.
     * This method ignores all errors. Rollback the active txn
     * if it's in the current thread.
     */
    public void closeImmediately() {
        closeStore(false, 0);
    }

    private void closeStore(boolean normalShutdown, int allowedCompactionTime) {
        // Rollback the active transaction if it's in the current thread for closing
        // this store and data consistency.
        rollback();

        // Try to do close.
        while (!isClosed(true)) {
            Thread cur = Thread.currentThread();
            if (closingThreadUpdater.compareAndSet(this,null, cur)) {
                // Reject any new txn.
                this.state = STATE_STOPPING;
                this.closingPanic = false;
                boolean failed = true;
                try {
                    doCloseStore(normalShutdown, allowedCompactionTime);
                    failed = false;
                } finally {
                    if (failed) {
                        // StackOverflowError etc ..
                        this.closingPanic = true;
                    }
                }
                return;
            } else if (cur.isInterrupted()) {
                return;
            }
        }
    }

    private void doCloseStore(boolean normalShutdown, int allowedCompactionTime) {
        // Wait all active transactions finished.
        while (!txCounterUpdater.compareAndSet(this,0, Long.MIN_VALUE)) {
            LockSupport.park(this);
        }

        // Do compact
        String tempName = null;
        try {
            if (normalShutdown && allowedCompactionTime != 0) {
                File tempFile = removeTempFile();
                if (tempFile != null) {
                    this.env.copy(tempFile.toPath(), CopyFlags.MDB_CP_COMPACT);
                    tempName = tempFile.getAbsolutePath();
                }
            }
        } finally {
            // Do close
            this.env.close();
            try {
                if (this.memFile != null && this.memFile.exists()) {
                    Files.delete(this.memFile.toPath());
                }
                // Complete compacting
                if (tempName != null) {
                    FileUtils.moveAtomicReplace(tempName, this.fileName);
                }
            } catch (Exception ignore) {
                // noop
            } finally {
                this.state = STATE_CLOSED;
                cleanup();
            }
        }
    }

    File getTempFile() {
        if (isPersistent()) {
            String p = this.fileName + Constants.SUFFIX_MDB_STORE_TEMP_FILE;
            return new File(p);
        } else {
            return null;
        }
    }

    File removeTempFile() {
        File tempFile = getTempFile();
        if (tempFile != null && (!tempFile.exists() || tempFile.delete())) {
            return tempFile;
        } else {
            return null;
        }
    }

    static class Savepoint {

        final long id;
        // Note that Txn.getId() is always its parent's!
        Txn<?> txn;
        private boolean dirty;
        private Savepoint parent;

        public Savepoint(long id, Txn<?> txn) {
            this.id = id;
            this.txn = txn;
        }

        public void commit() {
            this.txn.commit();
        }

        public void abort() {
            this.txn.abort();
        }

        public void close() {
            this.txn.close();
        }

        public void markDirty() {
            this.dirty = true;
        }

        public void clearDirty() {
            this.dirty = false;
        }
    }

    static class MDBThreadFactory implements ThreadFactory {

        private static final AtomicLongFieldUpdater<MDBThreadFactory> idUpdater
                = AtomicLongFieldUpdater.newUpdater(MDBThreadFactory.class, "id");

        private volatile long id;
        private final String prefix;

        MDBThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            String s = this.prefix + idUpdater.getAndIncrement(this);
            Thread t = new Thread(r, s);
            t.setDaemon(true);
            return t;
        }

    }

    static class LocalTxn {

        private final Txn<?> root;
        // Local maps includes txn dirty maps such as modified, volatile, deleting and
        // opening map, handled and cleared in commit() or rollback().
        private final Map<String, MDBMap<?, ?>> maps = new HashMap<>();
        private Semaphore openSem;
        // The reusable write buffer
        private WriteBuffer buffer;

        private Savepoint curr;
        private int binds = 1;

        private LocalTxn(long id, Txn<?> root) {
            this.root = root;
            this.curr = new Savepoint(id, root);
        }

        private void setSavepoint(Savepoint sp) {
            sp.parent = this.curr;
            this.curr = sp;
        }

        void incBinds() {
            this.binds++;
        }

        int decBinds() {
            return --this.binds;
        }

        boolean isReadOnly() {
            return this.root.isReadOnly();
        }

        WriteBuffer buffer() {
            if (this.buffer == null) {
                return this.buffer = new WriteBuffer(1024);
            } else {
                return this.buffer.clear();
            }
        }
    }

    /**
     * A builder for an MDBStore.
     */
    public static final class Builder {

        static final BufferProxy<?> defaultBufferProxy;

        static {
            File tmpdir = new File(System.getProperty("java.io.tmpdir"));
            if (!tmpdir.isDirectory() && !tmpdir.mkdirs()) {
                throw new ExceptionInInitializerError("tmpdir not found: "+ tmpdir);
            }
            defaultBufferProxy = ByteArrayProxy.PROXY_BA;
        }

        String fileName;
        boolean readOnly;
        long mapSize = 1L << 40;
        int maxDbs = 1 << 16;
        int maxReaders = 1024;
        boolean noSync;

        int lockTimeout;
        BufferProxy<?> bufferProxy = defaultBufferProxy;

        /**
         * Creates new instance of MDBStore.Builder.
         */
        public Builder() {

        }

        public MDBStore open() {
            return new MDBStore(this);
        }

        /**
         * Enable the flag {@link EnvFlags#MDB_NOSYNC} that provides extreme performance.
         * When this flag enabled, the txn doesn't call fsync(), and need to call {@link #sync()}
         * in application at appropriate time for persistency.
         * <p>
         * Note: it's enabled default in temporary store.
         *
         * @return the builder
         */
        public Builder noSync() {
            this.noSync = true;
            return this;
        }

        /**
         * Use the following file name. If the file does not exist, it is
         * automatically created. The parent directory already must exist.
         *
         * @param fileName the file name
         * @return this
         */
        public Builder fileName(String fileName) {
            this.fileName = fileName;
            return this;
        }

        /**
         * Open the file in read-only mode.
         * <p>
         * Please note a store may only be opened once in every JVM (no matter
         * whether it is opened in read-only or read-write mode).
         *
         * @return this
         */
        public Builder readOnly() {
            this.readOnly = true;
            return this;
        }

        /**
         * Set the store max size(default 1TB).
         *
         * @param mapSize the store database max size
         * @return this
         */
        public Builder mapSize(long mapSize) {
            if (mapSize < 0) {
                throw new IllegalArgumentException("mapSize "+ mapSize);
            }
            this.mapSize = mapSize;
            return this;
        }

        /**
         * Set the store max map count(default 65536).
         *
         * @param maxDbs the store database max size
         * @return this
         */
        public Builder maxDbs(int maxDbs) {
            if (maxDbs < 1) {
                throw new IllegalArgumentException("maxDbs "+ maxDbs);
            }
            this.maxDbs = maxDbs;
            return this;
        }

        /**
         * Set the store max reader count(default 1024).
         *
         * @param maxReaders the store max reader count
         * @return this
         */
        public Builder maxReaders(int maxReaders) {
            if (maxReaders < 1) {
                throw new IllegalArgumentException("maxReaders "+ maxReaders);
            }
            this.maxReaders = maxReaders;
            return this;
        }

        /**
         * Using the {@link BufferProxy} buffer proxy for building the {@link MDBStore}.
         * The default is the buffer proxy {@link ByteArrayProxy}.
         *
         * @param bufferProxy the buffer proxy, currently only supports {@link ByteArrayProxy#PROXY_BA},
         * {@link ByteBufferProxy#PROXY_OPTIMAL} or {@link ByteBufferProxy#PROXY_SAFE}.
         *
         * @param <T> the buffer type
         *
         * @return the builder
         * @throws java.lang.IllegalArgumentException if the bufferProxy doesn't meet the requirements
         * specified above.
         */
        public <T> Builder bufferProxy(BufferProxy<T> bufferProxy) {
            if ((bufferProxy instanceof ByteArrayProxy)
                    || (bufferProxy == ByteBufferProxy.PROXY_OPTIMAL)
                    || (bufferProxy == ByteBufferProxy.PROXY_SAFE)) {
                this.bufferProxy = bufferProxy;
                return this;
            } else {
                throw new IllegalArgumentException("bufferProxy");
            }
        }

        public Builder lockTimeout(int lockTimeout) {
            this.lockTimeout = lockTimeout;
            return this;
        }

    }

    static Class<?> getBufferClass(BufferProxy<?> bufferProxy) {
        if (bufferProxy instanceof ByteArrayProxy) {
            return byte[].class;
        } else if ((bufferProxy == ByteBufferProxy.PROXY_OPTIMAL)
                || (bufferProxy == ByteBufferProxy.PROXY_SAFE)) {
            return ByteBuffer.class;
        } else {
            throw new IllegalArgumentException("bufferProxy");
        }
    }

    static class WriteSemaphore {

        private static final AtomicReferenceFieldUpdater<WriteSemaphore, Object> holderUpdater
                = AtomicReferenceFieldUpdater.newUpdater(WriteSemaphore.class, Object.class, "holder");

        // The holder is a MDBSession or a thread.
        private volatile Object holder;
        private volatile Thread holdThread;
        private Thread writeThread;
        private final Semaphore sem;

        private WriteSemaphore() {
            this.sem = new Semaphore(1);
        }

        boolean heldWriteSem(Object holder) {
            return isHolder(holder) || isWriteThread();
        }

        Object getHolder() {
            return holderUpdater.get(this);
        }

        boolean isHolder(Object holder) {
            return holderUpdater.get(this) == holder;
        }

        boolean isDeadlock(Object holder) {
            return !isHolder(holder) && this.holdThread == Thread.currentThread();
        }

        boolean isHoldThread() {
            return this.holdThread == Thread.currentThread();
        }

        Thread getHoldThread() {
            return this.holdThread;
        }

        void setHoldThread(Object holder, Thread holdThread) {
            if (heldWriteSem(holder)) this.holdThread = holdThread;
        }

        boolean isWriteThread() {
            return this.writeThread == Thread.currentThread();
        }

        Thread getWriteThread() {
            return this.writeThread;
        }

        void setWriteThread(Object holder, Thread writeThread) {
            if (heldWriteSem(holder)) this.writeThread = writeThread;
        }

        /**
         * Acquire this semaphore.
         *
         * @param holder the semaphore holder
         * @param timeoutMs the timeout(ms)
         * @return true if acquired at this call, and false if acquired at last call
         * @throws LockTimeoutException if timeout
         * @throws StoreInterruptedException if interrupted
         */
        boolean acquire(Object holder, long timeoutMs) throws LockTimeoutException, StoreInterruptedException {
            if (heldWriteSem(holder)) {
                return false;
            }
            if (isDeadlock(holder)) {
                String t = Thread.currentThread().getName();
                String s = "Another holder "+ holder +" tries to acquire the write lock in the same thread "+ t;
                throw new StoreDeadlockException(s);
            }

            try {
                if (timeoutMs <= 0) {
                    this.sem.acquire();
                } else if (!this.sem.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS)) {
                    String m = holder + " opening write txn timeout("+ timeoutMs +"ms)";
                    throw new LockTimeoutException(m);
                }
                // ok.
                holderUpdater.set(this, holder);
                this.holdThread = Thread.currentThread();
                setWriteThread(holder, holder instanceof Thread ? (Thread) holder: null);
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StoreInterruptedException(holder + " opening write txn interrupted", e);
            }
        }

        void release(Object holder) {
            if (holderUpdater.compareAndSet(this, holder, null)) {
                this.holdThread = null;
                this.writeThread = null;
                this.sem.release();
            }
        }

    }

    public static class NotOpenException extends LmdbException {

        public NotOpenException() {
            super("MDBStore not open");
        }

    }

    public static class LockTimeoutException extends LmdbException {

        LockTimeoutException(String message) {
            super(message);
        }

        LockTimeoutException(String message, Throwable cause) {
            super(message, cause);
        }

    }

    public static class StoreInterruptedException extends LmdbException {

        StoreInterruptedException(String message) {
            super(message);
        }

        StoreInterruptedException(String message, InterruptedException cause) {
            super(message, cause);
        }

    }

    public static class StoreDeadlockException extends LmdbException {

        StoreDeadlockException(String message) {
            super(message);
        }

    }

    public static class FileLockedException extends LmdbException {

        FileLockedException(String message) {
            super(message);
        }

        FileLockedException(String message, Throwable cause) {
            super(message, cause);
        }

    }

    public static class SavepointInvalidException extends LmdbException {

        private final long savepointId;

        SavepointInvalidException(long savepointId) {
            super("Invalid MDBStore savepoint "+ savepointId);
            this.savepointId = savepointId;
        }

        public long getSavepointId() {
            return this.savepointId;
        }

    }

}
