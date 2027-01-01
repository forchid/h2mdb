/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore;

import org.h2.engine.CastDataProvider;
import org.h2.mvstore.type.DataType;
import org.lmdbjava.Cursor;
import org.lmdbjava.LmdbException;
import org.lmdbjava.Txn;

import java.util.*;
import java.util.concurrent.*;

import static java.util.concurrent.CompletableFuture.*;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The access to MDBStore for multi-thread, cross-thread or virtual thread.
 * The session instance is threadsafe.
 */
public class MDBSession implements AutoCloseable {

    private static final AtomicLong ID = new AtomicLong();

    final long id = ID.getAndIncrement();

    private final Lock lock;
    private long lockTimeout;
    private volatile boolean closed;

    final MDBStore store;
    final Object ownerId;
    final boolean readOnly;
    final Executor executor;

    private MDBStore.LocalTxn txnState;
    private CastDataProvider castDataProvider;
    private Supplier<CastDataProvider> prepareProvider;
    private Consumer<CastDataProvider> resumeProvider;

    MDBSession(MDBStore store, Object ownerId, boolean readOnly,
               long lockTimeout, Executor executor) {
        this.store = store;
        this.ownerId = ownerId;
        this.readOnly = readOnly;
        this.lock = new ReentrantLock();
        this.lockTimeout = lockTimeout;
        this.executor = executor;
    }

    public Object getOwnerId() {
        return this.ownerId;
    }

    public boolean isReadOnly() {
        return this.readOnly;
    }

    public void setLockTimeout(long lockTimeout) {
        this.lockTimeout = lockTimeout;
    }

    /**
     * The write thread name(only for test).
     *
     * @return the write thread name, or null if no.
     */
    public String getWriteThread() {
        Thread t = this.store.writeSem.getWriteThread();
        return t == null? null: t.getName();
    }

    public MDBSession getWriteSession() {
        Object holder = this.store.writeSem.getHolder();
        if (holder instanceof MDBSession) {
            return (MDBSession)holder;
        } else {
            return null;
        }
    }

    public boolean hasChanges() {
        if (this.readOnly || !this.store.writeSem.isHolder(this)) {
            return false;
        } else {
            return execute(this.store::isDirty);
        }
    }

    /**
     * Get the set of all map names.
     *
     * @return the set of names
     */
    public Set<String> getMapNames() {
        return execute(this.store::getMapNames);
    }

    public boolean hasMap(String name) {
        return execute(()-> this.store.hasMap(name));
    }

    /**
     * Get map by its name.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name map name
     * @return Map
     */
    public <K, V> SessionMap<K,V> getMap(String name) {
        MDBMap<K, V> map = this.execute(() -> this.store.getMap(name));
        return new SessionMap<>(this, map);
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
    public <K, V> SessionMap<K, V> openMap(String name) {
        return openMap(name, new MDBMap.Builder<>());
    }

    /**
     * Open a map with the given builder. The map is automatically create if it
     * does not yet exist in a read-write txn. If a map with this name is already
     * open, this map is returned.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param name the name of the map
     * @param builder the map builder
     * @return the map
     * @throws org.lmdbjava.Dbi.KeyNotFoundException if the named map not found in a readonly txn.
     */
    public <M extends MDBMap<K, V>, K, V> SessionMap<K, V> openMap(String name, MDBMap.MapBuilder<M, K, V> builder) {
        return new SessionMap<>(this, execute(() -> this.store.openMap(name, builder)));
    }

    /**
     * Prepare map removal from the store. It's still held in maps, so actual removal is delayed
     * until all of its usages (iterators etc.) are completed.
     *
     * @param map the map to remove
     */
    public void removeMap(MDBMap<?, ?> map) {
        if (map instanceof SessionMap) {
            SessionMap<?, ?> sessMap = (SessionMap<?, ?>) map;
            execute(() -> this.store.removeMap(sessMap.map));
        } else {
            execute(() -> this.store.removeMap(map));
        }
    }

    /**
     * Remove map by name.
     *
     * @param name the map name
     */
    public void removeMap(String name) {
        execute(() -> this.store.removeMap(name));
    }

    /**
     * Commit the session transaction, ignore if no active one.
     */
    public void commit() {
        commit(false);
    }

    /**
     * Commit the session transaction, ignore if no active one.
     *
     * @param close true if close this session after commit.
     */
    public void commit(boolean close) {
        execute(this.store::commit, true, close);
    }

    /**
     * Rollback the session transaction, ignore if no active one.
     */
    public void rollback() {
        rollback(false);
    }

    /**
     * Rollback the session transaction, ignore if no active one.
     *
     * @param close true if close this session after rollback.
     */
    public void rollback(boolean close) {
        execute(this.store::rollback, true, close);
    }

    /**
     * Set a new session savepoint. The ability of read or write decided by its parent's.
     *
     * @return the savepoint id
     */
    public long setSavepoint() {
        return execute(this.store::setSavepoint);
    }

    /**
     * Rollback to the specified savepoint.
     *
     * @param savepointId the savepoint id to rollback
     * @throws org.h2.mdbstore.MDBStore.SavepointInvalidException
     *  if the savepointId not found.
     */
    public void rollbackToSavepoint(long savepointId) {
        execute(() -> this.store.rollbackToSavepoint(savepointId));
    }

    /**
     * Force all stored changes to be written to the storage.
     * It usually doesn't need. Only need to do this when enabling
     * {@link MDBStore.Builder#noSync()}.
     *
     */
    public void sync() {
        execute(this.store::sync);
    }

    private boolean hasActiveTx() {
        if (this.readOnly) {
            return this.txnState != null;
        } else {
            return this.store.writeSem.heldWriteSem(this);
        }
    }

    @Override
    public String toString() {
        return "MDBSession#"+ this.id;
    }

    @Override
    public void close() {
        if (this.closed) {
            return;
        }

        this.lock.lock();
        try {
            if (this.closed) {
                return;
            }
            if (hasActiveTx()) {
                rollback();
            }
            this.closed = true;
        } finally {
            this.lock.unlock();
        }
    }

    <R> R execute(Supplier<R> supplier) {
        if (isWriteThread()) {
            return supplier.get();
        }

        checkNotClosed();
        ExecuteResult<R> res = new ExecuteResult<>();
        this.lock.lock();
        try {
            checkNotClosed();
            boolean failed = true;
            boolean xlock = !this.readOnly;
            boolean isNew = xlock && tryAcquireWrite();
            try {
                CompletableFuture<Void> f = runAsync(
                        () -> {
                            prepare(xlock);
                            try {
                                res.result = supplier.get();
                            } catch (OutOfMemoryError oom) {
                                handleOom(oom);
                            } finally {
                                res.needRelease = cleanup(xlock);
                            }
                        },
                        this.executor);
                failed = false;
                f.join();
                if (res.needRelease) {
                    releaseWrite();
                }
                return res.result;
            } catch (CompletionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException) {
                    throw (RuntimeException) cause;
                } else {
                    String m = e.getMessage();
                    throw new LmdbException(m, cause);
                }
            } finally {
                if (isNew && failed) {
                    releaseWrite();
                }
            }
        } finally {
            this.lock.unlock();
        }
    }

    private void execute(Runnable r) {
        execute(r, false, false);
    }

    private void execute(Runnable r, boolean isTxOp, boolean close) {
        if (isWriteThread()) {
            r.run();
            if (close) close();
            return;
        }

        checkNotClosed();
        this.lock.lock();
        try {
            if (isTxOp && !hasActiveTx()) {
                if (close) close();
                return;
            }

            checkNotClosed();
            boolean failed = true;
            boolean xlock = !this.readOnly;
            boolean isNew = xlock && tryAcquireWrite();
            try {
                CompletableFuture<Boolean> f = supplyAsync(
                        () -> {
                            boolean needClean;
                            prepare(xlock);
                            try {
                                r.run();
                            } catch (OutOfMemoryError oom) {
                                handleOom(oom);
                            } finally {
                                needClean = cleanup(xlock);
                            }
                            return needClean;
                        },
                        this.executor);
                failed = false;
                boolean needClean = f.join();
                if (needClean) {
                    releaseWrite();
                }
                if (close) close();
            } catch (CompletionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException) {
                    throw (RuntimeException)cause;
                } else {
                    String m = e.getMessage();
                    throw new LmdbException(m, cause);
                }
            } finally {
                if (isNew && failed) {
                    releaseWrite();
                }
            }
        } finally {
            this.lock.unlock();
        }
    }

    private boolean isWriteThread() {
        return this.store.writeSem.isWriteThread();
    }

    private boolean tryAcquireWrite() {
        boolean isNew = this.store.writeSem.acquire(this, this.lockTimeout);
        this.store.writeSem.setHoldThread(this, Thread.currentThread());
        return isNew;
    }

    private void releaseWrite() {
        if (this.readOnly) {
            throw new Txn.ReadWriteRequiredException();
        }
        this.store.writeSem.release(this);
    }

    private void prepare(boolean xlock) {
        MDBStore.LocalTxn localTxn = this.store.localTxn.get();
        if (xlock) {
            // Note that the writer txn must be bound to a platform thread, so here
            // is different with the reader txn.
            if (localTxn == null) {
                this.store.writeSem.setWriteThread(this, Thread.currentThread());
                this.store.begin(false);
            } else if (localTxn.isReadOnly()) {
                throw new Txn.ReadWriteRequiredException();
            }
        } else {
            MDBStore.LocalTxn txnState = this.txnState;
            if (txnState == null) {
                if (localTxn != null) {
                    throw new IllegalStateException("There was a txn in the current thread");
                }
                this.store.begin(true);
            } else if (txnState.isReadOnly()) {
                if (txnState != localTxn && localTxn != null) {
                    throw new IllegalStateException("Another txn existing in the same thread");
                }
                txnState.incBinds();
                this.store.localTxn.set(txnState);
            } else {
                throw new Txn.ReadOnlyRequiredException();
            }
        }
        Supplier<CastDataProvider> prepareProvider = this.prepareProvider;
        if (prepareProvider != null) {
            this.castDataProvider = prepareProvider.get();
        }
    }

    private boolean cleanup(boolean xlock) {
        try {
            MDBStore.LocalTxn localTxn = this.store.localTxn.get();
            if (xlock) {
                if (localTxn != null && localTxn.isReadOnly()) {
                    throw new Txn.ReadWriteRequiredException();
                }
                return localTxn == null;
            } else {
                if (localTxn != null) {
                    MDBStore.LocalTxn txnState = this.txnState;
                    if (txnState != null && txnState != localTxn) {
                        throw new IllegalStateException("There is another txn in the same thread");
                    }
                    if (localTxn.isReadOnly()) {
                        if (localTxn.decBinds() == 0) {
                            this.store.localTxn.remove();
                        }
                    } else {
                        throw new Txn.ReadOnlyRequiredException();
                    }
                }
                this.txnState = localTxn;
                return false;
            }
        } finally {
            CastDataProvider castDataProvider = this.castDataProvider;
            this.castDataProvider = null;
            Consumer<CastDataProvider> resumeProvider = this.resumeProvider;
            if (resumeProvider != null) {
                resumeProvider.accept(castDataProvider);
            }
        }
    }

    private void checkNotClosed() {
        if (this.closed) {
            throw new MDBSessionClosedException(this + " closed");
        }
    }

    private void handleOom(OutOfMemoryError oom) {
        if (!this.readOnly) this.store.rollback();
        throw oom;
    }

    public void setCastDataProviderHandlers(Supplier<CastDataProvider> prepareProvider,
                                            Consumer<CastDataProvider> resumeProvider) {
        this.lock.lock();
        try {
            this.prepareProvider = prepareProvider;
            this.resumeProvider = resumeProvider;
        } finally {
            this.lock.unlock();
        }
    }

    public static class MDBSessionClosedException extends LmdbException {

        MDBSessionClosedException() {
            this("MDBSession closed");
        }

        MDBSessionClosedException(String message) {
            super(message);
        }

        MDBSessionClosedException(String message, Throwable cause) {
            super(message, cause);
        }

    }

    private static class ExecuteResult<R> {
        R result;
        boolean needRelease;
    }

    public static class SessionCursor<K, V> extends MDBCursor<K, V> implements Iterator<K> {

        final MDBSession session;
        final MDBCursor<K, V> base;

        private List<Map.Entry<K, V>> batch;
        private int ptr;
        private Map.Entry<K, V> curr;

        SessionCursor(MDBSession session, MDBCursor<K, V> base) {
            super(base.onlyKey);
            this.session = session;
            this.base = base;
        }

        @Override
        public boolean hasNext() {
            if (this.batch != null) {
                if (this.batch.isEmpty()) {
                    return false;
                }
                if (this.ptr < this.batch.size()) {
                    return true;
                }
            }

            this.batch = this.session.execute(this.base::fetch);
            this.ptr = 0;
            return !this.batch.isEmpty();
        }

        @Override
        public K next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            this.curr = this.batch.get(this.ptr);
            this.ptr++;
            return this.curr.getKey();
        }

        /**
         * Get the last read key if there was one.
         *
         * @return the key or null
         */
        @Override
        public K getKey() {
            return this.curr.getKey();
        }

        /**
         * Get the last read value if there was one.
         *
         * @return the value or null
         */
        @Override
        public V getValue() {
            if (this.onlyKey) {
                throw new UnsupportedOperationException("onlyKey");
            }
            return this.curr.getValue();
        }

        @Override
        public void close() {
            this.session.execute(this.base::close);
        }

    }

    private static class SessionKeyList<K> extends AbstractList<K> {

        final MDBSession session;
        final List<K> base;

        SessionKeyList(MDBSession session, List<K> base) {
            this.session = session;
            this.base = base;
        }

        @Override
        public K get(int index) {
            return this.session.execute(() -> this.base.get(index));
        }

        @Override
        public int size() {
            return this.session.execute(this.base::size);
        }

        @Override
        public boolean isEmpty() {
            return this.session.execute(this.base::isEmpty);
        }

        @Override
        public int indexOf(Object key) {
            return this.session.execute(() -> this.base.indexOf(key));
        }
    }

    private static class SessionEntrySet<K, V> extends MDBMap.EntrySet<K, V> {

        final MDBSession session;
        final MDBMap.EntrySet<K, V> entrySet;

        SessionEntrySet(MDBSession session, SessionMap<K, V> map, MDBMap.EntrySet<K, V> entrySet) {
            super(map);
            this.session = session;
            this.entrySet = entrySet;
        }

        @Override
        public SessionEntryIterator<K, V> iterator() {
            MDBMap.EntryIterator<K, V> it = this.session.execute(this.entrySet::iterator);
            boolean failed = true;
            try {
                SessionEntryIterator<K, V> r = new SessionEntryIterator<>(this, it);
                failed = false;
                return r;
            } finally {
                if (failed) it.close();
            }
        }

    }

    private static class SessionEntryIterator<K, V> extends MDBMap.EntryIterator<K, V> {

        final SessionEntrySet<K, V> entrySet;
        final MDBMap.EntryIterator<K, V> base;
        private List<Map.Entry<K, V>> batch;
        private int ptr;

        SessionEntryIterator(SessionEntrySet<K, V> entrySet, MDBMap.EntryIterator<K, V> base) {
            this.entrySet = entrySet;
            this.base = base;
        }

        @Override
        public boolean hasNext() {
            if (this.batch != null) {
                if (this.batch.isEmpty()) {
                    return false;
                }
                if (this.ptr < this.batch.size()) {
                    return true;
                }
            }

            this.batch = this.entrySet.session.execute(this.base::fetch);
            this.ptr = 0;
            return !this.batch.isEmpty();
        }

        @Override
        public Map.Entry<K, V> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Map.Entry<K, V> entry = this.batch.get(this.ptr);
            this.ptr++;
            return entry;
        }

        @Override
        public void close() {
            this.entrySet.session.execute(this.base::close);
        }

    }

    public static class SessionMap<K, V> extends MDBMap<K, V> {

        final MDBSession session;
        private final MDBMap<K, V> map;

        SessionMap(MDBSession session, MDBMap<K, V> map) {
            this.session = session;
            this.map = map;
        }

        @Override
        public V put(K key, V value) {
            return this.session.execute(() -> this.map.put(key, value));
        }

        @Override
        public void append(K key, V value) {
            this.session.execute(() -> this.map.append(key, value));
        }

        @Override
        public V putIfAbsent(K key, V value) {
            return this.session.execute(() -> this.map.putIfAbsent(key, value));
        }

        @Override
        public DataType<K> getKeyType() {
            return this.map.getKeyType();
        }

        @Override
        public DataType<V> getValueType() {
            return this.map.getValueType();
        }

        @Override
        public MDBMap.EntrySet<K, V> entrySet() {
            MDBMap.EntrySet<K, V> entrySet = this.session.execute(this.map::entrySet);
            if (entrySet instanceof EmptyEntrySet) {
                return entrySet;
            } else {
                return new SessionEntrySet<>(this.session, this, entrySet);
            }
        }

        @Override
        public Set<K> keySet() {
            return this.session.execute(this.map::keySet);
        }

        @Override
        public List<K> keyList() {
            List<K> keyList = this.session.execute(this.map::keyList);
            return new SessionKeyList<>(this.session, keyList);
        }

        @Override
        public K firstKey() {
            return this.session.execute(this.map::firstKey);
        }

        @Override
        public K lastKey() {
            return this.session.execute(this.map::lastKey);
        }

        @Override
        public Entry<K, V> firstEntry() {
            return this.session.execute(this.map::firstEntry);
        }

        @Override
        public Entry<K, V> lastEntry() {
            return this.session.execute(this.map::lastEntry);
        }

        @Override
        public K ceilingKey(K key) {
            return this.session.execute(() -> this.map.ceilingKey(key));
        }

        @Override
        public K floorKey(K key) {
            return this.session.execute(() -> this.map.floorKey(key));
        }

        @Override
        public K lowerKey(K key) {
            return this.session.execute(() -> this.map.lowerKey(key));
        }

        @Override
        public K higherKey(K key) {
            return this.session.execute(() -> this.map.higherKey(key));
        }

        @Override
        public K getKey(long index) {
            return this.session.execute(() -> this.map.getKey(index));
        }

        @Override
        public long getKeyIndex(K key) {
            return this.session.execute(() -> this.map.getKeyIndex(key));
        }

        @Override
        public V get(Object key) {
            return this.session.execute(() -> this.map.get(key));
        }

        @Override
        protected SessionCursor<K, V> doCursor(K from, K to, boolean reverse, boolean onlyKey) {
            MDBCursor<K, V> cursor = this.session.execute(() -> this.map.doCursor(from, to, reverse, onlyKey));
            boolean failed = true;
            try {
                SessionCursor<K, V> c = new SessionCursor<>(this.session, cursor);
                failed = false;
                return c;
            } finally {
                if (failed) cursor.close();
            }
        }

        @Override
        public int size() {
            return this.session.execute(this.map::size);
        }

        @Override
        public String getName() {
            return this.map.getName();
        }

        @Override
        public long sizeAsLong() {
            return this.session.execute(this.map::sizeAsLong);
        }

        @Override
        public V remove(Object key) {
            return this.session.execute(()-> this.map.remove(key));
        }

        @Override
        public boolean remove(Object key, Object value) {
            return this.session.execute(()-> this.map.remove(key, value));
        }

        @Override
        public boolean replace(K key, V oldValue, V newValue) {
            return this.session.execute(()-> this.map.replace(key, oldValue, newValue));
        }

        @Override
        public V replace(K key, V value) {
            return this.session.execute(()-> this.map.replace(key, value));
        }

        @Override
        public boolean containsKey(Object key) {
            return this.session.execute(()-> this.map.containsKey(key));
        }

        @Override
        public void clear() {
            this.session.execute(this.map::clear);
        }

        @Override
        public void setVolatile(boolean isVolatile) {
            this.session.execute(()-> this.map.setVolatile(isVolatile));
        }

        @Override
        public boolean isVolatile() {
            return this.session.execute(this.map::isVolatile);
        }

        @Override
        Cursor<?> openCursor() {
            return this.session.execute(this.map::openCursor);
        }

        @Override
        public boolean isEmpty() {
            return this.session.execute(this.map::isEmpty);
        }

        @Override
        int getStateFlags() {
            return this.session.execute(this.map::getStateFlags);
        }

        @Override
        void setStateFlags(int stateFlags) {
            this.session.execute(() -> this.map.setStateFlags(stateFlags));
        }

        @Override
        void rollbackState() {
            this.session.execute(this.map::rollbackState);
        }

        @Override
        boolean isNormal() {
            return this.session.execute(this.map::isNormal);
        }

        @Override
        boolean isDeleting() {
            return this.session.execute(this.map::isDeleting);
        }

        @Override
        void setDeleted() {
            this.session.execute(this.map::setDeleted);
        }

        @Override
        boolean isDeleted() {
            return this.session.execute(this.map::isDeleted);
        }

        @Override
        void setLocal(boolean local) {
            this.session.execute(() -> this.map.setLocal(local));
        }

        @Override
        boolean isLocal() {
            return this.session.execute(this.map::isLocal);
        }

        @Override
        void markDirty(long newEntries) {
            this.session.execute(() -> this.map.markDirty(newEntries));
        }

        @Override
        void cleanDirty() {
            this.session.execute(this.map::cleanDirty);
        }

        @Override
        void drop(boolean del) {
            this.session.execute(() -> this.map.drop(del));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }

            if (o instanceof SessionMap) {
                SessionMap<?, ?> m = (SessionMap<?, ?>)o;
                return this.map.equals(m.map);
            } else {
                return this.map.equals(o);
            }
        }

    }

}
