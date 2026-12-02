/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.mdbstore;

import org.h2.engine.Constants;
import org.h2.mvstore.DataUtils;
import org.h2.mvstore.type.*;
import org.h2.store.fs.FileUtils;
import org.h2.util.IOUtils;
import org.lmdbjava.*;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import static java.nio.file.StandardOpenOption.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import static java.lang.ThreadLocal.withInitial;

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

    // Txn states.
    private final ThreadLocal<LocalTxn> localTxn = new ThreadLocal<>();
    // Local maps includes txn dirty maps such as modified, volatile, deleting and
    // opening map, handled and cleared in commit() or rollback().
    private final ThreadLocal<Map<String, MDBMap<?, ?>>> localMaps = withInitial(HashMap::new);
    private final ThreadLocal<Semaphore> localOpenSem = new ThreadLocal<>();

    private volatile int state = STATE_OPEN;
    private volatile boolean closingPanic;
    private final AtomicReference<Thread> closingThread = new AtomicReference<>();

    private final String fileName;
    private final File memFile;
    private FileChannel lockChan;
    private FileLock fileLock;
    private final Env<?> env;
    private final Class<?> bufferClass;
    private final AtomicLong nextSavepoint = new AtomicLong();
    private final AtomicLong txnCounter = new AtomicLong(0);
    private final Semaphore writeSem = new Semaphore(1);
    private final Semaphore openMapSem = new Semaphore(1);
    private final long lockTimeout;
    private final ConcurrentMap<String, MDBMap<?, ?>> sharedMaps = new ConcurrentHashMap<>();

    private final MDBMap<String, Integer> mapStates;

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
            String lockName = this.fileName + ".flock";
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
                if (failed) closeFileLock();
            }
        }

        this.lockTimeout = builder.lockTimeout;
        boolean failed = true;
        try {
            this.bufferClass = getBufferClass(builder.bufferProxy);
            Env.Builder<?> eb = Env.create(builder.bufferProxy)
                    .setMapSize(builder.mapSize)
                    .setMaxDbs(builder.maxDbs)
                    .setMaxReaders(builder.maxReaders);
            File path = this.fileName == null ?
                    this.memFile : new File(this.fileName);
            List<EnvFlags> envFlags = new ArrayList<>(4);
            envFlags.add(EnvFlags.MDB_NOSUBDIR);
            if (builder.readOnly) {
                envFlags.add(EnvFlags.MDB_RDONLY_ENV);
            }
            if (builder.noSync || !isPersistent()) {
                envFlags.add(EnvFlags.MDB_NOSYNC);
            }
            this.env = eb.open(path, envFlags.toArray(new EnvFlags[0]));
            failed = false;
        } finally {
            if (failed) closeFileLock();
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
                    this.env.close();
                    closeFileLock();
                }
            }
        }
    }

    private void closeFileLock() {
        try {
            FileLock lock = this.fileLock;
            if (lock != null) {
                try {
                    lock.release();
                    this.fileLock = null;
                } catch (IOException ignore) {}
            }
        } finally {
            IOUtils.closeSilently(this.lockChan);
            this.lockChan = null;
        }
    }

    private MDBMap<String, Integer> openMapStates() {
        MDBMap.Builder<String, Integer> builder = new MDBMap.Builder<String, Integer>()
                .keyType(StringDataType.INSTANCE)
                .valueType(IntegerDataType.INSTANCE);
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
        LocalTxn tx = this.localTxn.get();
        if (tx == null) begin();
        return this.localTxn.get().curr.txn;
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
     */
    public void begin(boolean readOnly) {
        LocalTxn local = this.localTxn.get();
        if (local != null) {
            commit();
        }

        // Support single writer and waiting timeout
        if (!readOnly) {
            checkOpen();
            try {
                Semaphore sem = this.writeSem;
                long timeout = this.lockTimeout;
                if (timeout <= 0) {
                    sem.acquire();
                } else if (!sem.tryAcquire(timeout, TimeUnit.MILLISECONDS)) {
                    throw new LockTimeoutException("Opening write txn timeout");
                }
                // ok.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StoreInterruptedException("Opening write txn interrupted", e);
            }
        }

        Txn<?> tx = null;
        boolean failed = true;
        try {
            this.txnCounter.getAndIncrement();
            checkOpen();
            if (readOnly) tx = this.env.txnRead();
            else tx = this.env.txnWrite();
            long id = this.nextSavepoint.getAndIncrement();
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
        Savepoint curr = local.curr;

        while (curr.txn != local.root) {
            Savepoint parent = curr.parent;
            try {
                local.curr = parent;
                long id = curr.id;
                curr.abort();
                if (id == savepointId) {
                    return;
                }
            } finally {
                curr.close();
            }
            curr.parent = null;
            curr = local.curr;
        }

        throw new SavepointInvalidException(savepointId);
    }

    private <B> Savepoint doSetSavepoint(Env<B> env) {
        @SuppressWarnings("unchecked")
        Txn<B> parent = (Txn<B>)currentTxn();
        Txn<B> child;
        if (parent.isReadOnly()) {
            child = env.txn(parent, TxnFlags.MDB_RDONLY_TXN);
        } else {
            child = env.txn(parent);
        }
        boolean failed = true;
        try {
            long id = this.nextSavepoint.getAndIncrement();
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

        Map<String, MDBMap<?, ?>> localMaps = this.localMaps.get();
        Iterator<Map.Entry<String, MDBMap<?, ?>>> mapIterator = null;
        Txn<?> tx = local.root;
        boolean readOnly = tx.isReadOnly();
        if (!localMaps.isEmpty()) {
            Set<Map.Entry<String, MDBMap<?, ?>>> maps = localMaps.entrySet();
            if (!readOnly) {
                for (Map.Entry<String, MDBMap<?, ?>> item : maps) {
                    MDBMap<?, ?> map = item.getValue();
                    if (map.isVolatile() && !map.isDeleting()) {
                        map.clear();
                    }
                }
            }
            mapIterator = maps.iterator();
        }
        tx.commit();

        try {
            tx.close();
            while (mapIterator != null && mapIterator.hasNext()) {
                Map.Entry<String, MDBMap<?, ?>> item = mapIterator.next();
                String name = item.getKey();
                MDBMap<?, ?> map = item.getValue();
                if (map.isDeleting()) {
                    // Remove it, because its types may be different when next opening.
                    // Here only the read-write txn reached.
                    this.sharedMaps.remove(name);
                    map.setDeleted();
                } else {
                    // An opening map(include volatile new map) into shared.
                    this.sharedMaps.put(name, map);
                }
                map.cleanDirty();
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
                Map<String, MDBMap<?, ?>> localMaps = this.localMaps.get();
                if (!localMaps.isEmpty()) {
                    Iterator<Map.Entry<String, MDBMap<?, ?>>> mapIterator;
                    mapIterator = localMaps.entrySet().iterator();
                    while (mapIterator.hasNext()) {
                        Map.Entry<String, MDBMap<?, ?>> item = mapIterator.next();
                        MDBMap<?, ?> map = item.getValue();
                        map.rollbackState();
                        mapIterator.remove();
                    }
                }
            }
        } finally {
            finishTx(readOnly);
        }
    }

    private void finishTx(boolean readOnly) {
        Semaphore openSem = localOpenSem.get();
        if (openSem != null) {
            openSem.release();
            localOpenSem.remove();
        }
        this.localTxn.remove();
        long n = this.txnCounter.decrementAndGet();
        try {
            if (!readOnly) this.writeSem.release();
        } finally {
            Thread closer = this.closingThread.get();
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
        MDBMap<K, V> map = (MDBMap<K, V>) localMaps.get().get(name);
        if (map != null) {
            return map.isDeleting()? null: map /* a new */;
        } else {
            return (MDBMap<K, V>) sharedMaps.get(name);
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
        MDBMap<?, ?> map = localMaps.get().get(name);
        if (map != null && !map.isDeleting()) {
            return true;
        }

        map = this.sharedMaps.get(name);
        if (map != null && !map.isDeleting() && !map.isDeleted()) {
            return true;
        }

        return this.mapStates.containsKey(name);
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
        if (!internal && (MAP_STATE_NAME.equals(name))) {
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
        byte[] nbs = name.getBytes(StandardCharsets.UTF_8);

        DataTypeWrapper<K> keyTypeWrapper = new DataTypeWrapper<>();
        Comparator<B> comparator = (a, b) -> {
            DataType<K> keyType = keyTypeWrapper.dataType;
            K ka = keyType.read(MDBMap.buffer(a).slice());
            K kb = keyType.read(MDBMap.buffer(b).slice());
            return keyType.compare(ka, kb);
        };

        @SuppressWarnings("unchecked")
        Txn<B> tx = (Txn<B>)currentTxn();
        @SuppressWarnings("unchecked")
        M map = (M)getMap(name); // Check again: a thread might open one.
        if (map == null) {
            Semaphore sem = null;
            try {
                if (localOpenSem.get() == null) {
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

            boolean failed = true, isShared = true;
            try {
                @SuppressWarnings("unchecked")
                M m = (M)getMap(name); // Check again!
                if (m == null) {
                    boolean nativeCb = true;
                    Dbi<B> dbi;
                    if (tx.isReadOnly()) dbi = env.openDbi(tx, nbs, comparator, nativeCb);
                    else dbi = env.openDbi(tx, nbs, comparator, nativeCb, DbiFlags.MDB_CREATE);
                    c.put("dbi", dbi);
                    map = builder.create(this, c);
                    keyTypeWrapper.dataType = map.getKeyType();
                    // Now caching the map in local, and put it into shared after tx commited or
                    // remove it from local if tx rollback.
                    localMaps.get().put(name, map);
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
                localOpenSem.set(sem);
            }
            if (!isShared && !internal) {
                Integer state = this.mapStates.get(name);
                if (state == null) {
                    this.mapStates.put(name, map.getState());
                } else {
                    // Note that even if a volatile map, no need to clear it
                    // for cleared or rollback in last tx.
                    map.setState(state);
                }
            }
        }

        return map;
    }

    <K, V> void saveState(MDBMap<K,V> map, int newState) {
        this.mapStates.put(map.getName(), newState);
    }

    <K, V> void markDirty(MDBMap<K,V> map, boolean cacheMap) {
        if (cacheMap) localMaps.get().put(map.getName(), map);
        this.localTxn.get().curr.markDirty();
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
        try (MDBCursor<String, ?> it = this.mapStates.keyIterator()) {
            while (it.hasNext()) {
                set.add(it.next());
            }
            return set;
        }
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

        AtomicReference<Thread> ref = this.closingThread;
        Thread clo = ref.get();
        Thread cur = Thread.currentThread();
        if (clo != cur) {
            long nanos = 100_000_000L;
            while (this.state != STATE_CLOSED) {
                if (this.closingPanic && ref.compareAndSet(clo, null)) {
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
            if (this.closingThread.compareAndSet(null, cur)) {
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
        while (!this.txnCounter.compareAndSet(0, Long.MIN_VALUE)) {
            LockSupport.park(this);
        }

        // Do compact
        String tempName = null;
        try {
            if (normalShutdown && allowedCompactionTime != 0) {
                File tempFile = removeTempFile();
                if (tempFile != null) {
                    this.env.copy(tempFile, CopyFlags.MDB_CP_COMPACT);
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
                closeFileLock();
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

    private static class LocalTxn {

        final Txn<?> root;
        Savepoint curr;

        LocalTxn(long id, Txn<?> root) {
            this.root = root;
            this.curr = new Savepoint(id, root);
        }

        public void setSavepoint(Savepoint sp) {
            sp.parent = this.curr;
            this.curr = sp;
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
        long mapSize = 64L << 30;
        int maxDbs = 1 << 16;
        int maxReaders = 1 << 10;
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
         * Set the store max size(default 64GB).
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
            super("Invalid savepoint "+ savepointId);
            this.savepointId = savepointId;
        }

        public long getSavepointId() {
            return this.savepointId;
        }

    }

}
