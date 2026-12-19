/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore.db;

import org.h2.engine.Constants;
import org.h2.engine.Database;
import org.h2.expression.Expression;
import org.h2.mdbstore.MDBSession;
import org.h2.mdbstore.MDBStore;
import org.h2.message.DbException;
import org.h2.result.ResultExternal;
import org.h2.result.SortOrder;
import org.h2.store.fs.FileUtils;
import org.h2.util.TempFileDeleter;
import org.h2.value.Value;

import java.io.IOException;
import java.lang.ref.Reference;
import java.util.Collection;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Temporary result.
 *
 * <p>
 * A separate MDBStore in a temporary file is used for each result. The file is
 * removed when this result and all its copies are closed.
 * {@link TempFileDeleter} is also used to delete this file if results are not
 * closed properly.
 * </p>
 */
public abstract class MDBTempResult implements ResultExternal {

    private static final class CloseImpl implements AutoCloseable {
        /**
         * MVStore.
         */
        private final MDBStore store;

        private final MDBSession session;

        /**
         * File name.
         */
        private final String fileName;

        CloseImpl(MDBStore store, MDBSession session, String fileName) {
            this.store = store;
            this.session = session;
            this.fileName = fileName;
        }

        @Override
        public void close() {
            this.session.rollback(true);
            this.store.closeImmediately();
            FileUtils.tryDelete(fileName);
        }

    }

    /**
     * Creates MDBStore-based temporary result.
     *
     * @param database
     *            database
     * @param expressions
     *            expressions
     * @param distinct
     *            is output distinct
     * @param distinctIndexes
     *            indexes of distinct columns for DISTINCT ON results
     * @param visibleColumnCount
     *            count of visible columns
     * @param resultColumnCount
     *            the number of columns including visible columns and additional
     *            virtual columns for ORDER BY and DISTINCT ON clauses
     * @param sort
     *            sort order, or {@code null}
     * @return temporary result
     */
    public static ResultExternal of(Database database, Expression[] expressions, boolean distinct,
            int[] distinctIndexes, int visibleColumnCount, int resultColumnCount, SortOrder sort) {
        return distinct || distinctIndexes != null || sort != null
                ? new MDBSortedTempResult(database, expressions, distinct, distinctIndexes, visibleColumnCount,
                        resultColumnCount, sort)
                : new MDBPlainTempResult(database, expressions, visibleColumnCount, resultColumnCount);
    }

    private final Database database;

    /**
     * MDBSession.
     */
    final MDBSession session;

    /**
     * Column expressions.
     */
    final Expression[] expressions;

    /**
     * Count of visible columns.
     */
    final int visibleColumnCount;

    /**
     * Total count of columns.
     */
    final int resultColumnCount;

    /**
     * Count of rows. Used only in a root results, copies always have 0 value.
     */
    int rowCount;

    /**
     * Parent store for copies. If {@code null} this result is a root result.
     */
    final MDBTempResult parent;

    /**
     * Count of child results.
     */
    int childCount;

    /**
     * Whether this result is closed.
     */
    boolean closed;

    /**
     * Temporary file deleter.
     */
    private final TempFileDeleter tempFileDeleter;

    /**
     * Closeable to close the storage.
     */
    private final CloseImpl closeable;

    /**
     * Reference to the record in the temporary file deleter.
     */
    private final Reference<?> fileRef;

    private final Lock lock = new ReentrantLock();

    /**
     * Creates a shallow copy of the result.
     *
     * @param parent
     *                   parent result
     */
    MDBTempResult(MDBTempResult parent) {
        this.parent = parent;
        this.database = parent.database;
        this.session = parent.session;
        this.expressions = parent.expressions;
        this.visibleColumnCount = parent.visibleColumnCount;
        this.resultColumnCount = parent.resultColumnCount;
        this.tempFileDeleter = null;
        this.closeable = null;
        this.fileRef = null;
    }

    /**
     * Creates a new temporary result.
     *
     * @param database
     *            database
     * @param expressions
     *            column expressions
     * @param visibleColumnCount
     *            count of visible columns
     * @param resultColumnCount
     *            total count of columns
     */
    MDBTempResult(Database database, Expression[] expressions, int visibleColumnCount, int resultColumnCount) {
        this.database = database;
        try {
            String fileName = FileUtils.createTempFile("h2tmp", Constants.SUFFIX_TEMP_FILE, true);
            MDBStore store = new MDBStore.Builder().fileName(fileName).noSync().mapSize(1L << 36).open();
            boolean failed = true;
            try {
                this.session = store.openSession(false);
                this.expressions = expressions;
                this.visibleColumnCount = visibleColumnCount;
                this.resultColumnCount = resultColumnCount;
                this.tempFileDeleter = database.getTempFileDeleter();
                this.closeable = new CloseImpl(store, this.session, fileName);
                this.fileRef = this.tempFileDeleter.addFile(this.closeable, this);
                failed = false;
            } finally {
                if (failed) {
                    store.closeImmediately();
                }
            }
        } catch (IOException e) {
            throw DbException.convert(e);
        }
        this.parent = null;
    }

    final protected void lock() {
        this.lock.lock();
    }

    final protected void unlock() {
        this.lock.unlock();
    }

    @Override
    public int addRows(Collection<Value[]> rows) {
        for (Value[] row : rows) {
            addRow(row);
        }
        return rowCount;
    }

    @Override
    public void close() {
        lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (parent != null) {
                parent.closeChild();
            } else {
                if (childCount == 0) {
                    delete();
                }
            }
        } finally {
            unlock();
        }
    }

    private void closeChild() {
        lock();
        try {
            if (--childCount == 0 && closed) {
                delete();
            }
        } finally {
            unlock();
        }
    }

    private void delete() {
        tempFileDeleter.deleteFile(fileRef, closeable);
    }

}
