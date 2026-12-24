/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.command;

import java.sql.SQLException;
import java.sql.SQLNonTransientException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Set;
import org.h2.api.ErrorCode;
import org.h2.engine.Constants;
import org.h2.engine.Database;
import org.h2.engine.DbObject;
import org.h2.engine.Mode.CharPadding;
import org.h2.engine.Session;
import org.h2.engine.SessionLocal;
import org.h2.expression.ParameterInterface;
import org.h2.message.DbException;
import org.h2.message.Trace;
import org.h2.result.BatchResult;
import org.h2.result.MergedResult;
import org.h2.result.ResultInterface;
import org.h2.result.ResultWithGeneratedKeys;
import org.h2.result.ResultWithPaddedStrings;
import org.h2.table.Table;
import org.h2.util.Utils;
import org.h2.value.Value;

/**
 * Represents a SQL statement. This object is only used on the server side.
 */
public abstract class Command implements CommandInterface {

    /**
     * The session.
     */
    protected final SessionLocal session;

    /**
     * The last start time.
     */
    protected long startTimeNanos;

    /**
     * The trace module.
     */
    private final Trace trace;

    /**
     * If this query was canceled.
     */
    private volatile boolean cancel;

    private final String sql;

    private boolean canReuse;

    Command(SessionLocal session, String sql) {
        this.session = session;
        this.sql = sql;
        trace = getDatabase().getTrace(Trace.COMMAND);
    }

    /**
     * Check if this command is transactional.
     * If it is not, then it forces the current transaction to commit.
     *
     * @return true if it is
     */
    public abstract boolean isTransactional();

    /**
     * Check if this command is a query.
     *
     * @return true if it is
     */
    @Override
    public abstract boolean isQuery();

    /**
     * Get the list of parameters.
     *
     * @return the list of parameters
     */
    @Override
    public abstract ArrayList<? extends ParameterInterface> getParameters();

    /**
     * Check if this command is read only.
     *
     * @return true if it is
     */
    public abstract boolean isReadOnly();

    /**
     * Get an empty result set containing the metadata.
     *
     * @return an empty result set
     */
    public abstract ResultInterface queryMeta();

    /**
     * Execute an updating statement (for example insert, delete, or update), if
     * this is possible.
     *
     * @param generatedKeysRequest
     *            {@code false} if generated keys are not needed, {@code true} if
     *            generated keys should be configured automatically, {@code int[]}
     *            to specify column indices to return generated keys from, or
     *            {@code String[]} to specify column names to return generated keys
     *            from
     * @return the update count and generated keys, if any
     * @throws DbException if the command is not an updating statement
     */
    public abstract ResultWithGeneratedKeys update(Object generatedKeysRequest);

    /**
     * Execute a query statement, if this is possible.
     *
     * @param maxrows the maximum number of rows returned
     * @return the local result set
     * @throws DbException if the command is not a query
     */
    public abstract ResultInterface query(long maxrows);

    @Override
    public final ResultInterface getMetaData() {
        return queryMeta();
    }

    /**
     * Start the stopwatch.
     */
    void start() {
        if (trace.isInfoEnabled() || getDatabase().getQueryStatistics()) {
            startTimeNanos = Utils.currentNanoTime();
        }
    }

    void setProgress(Database database, int state) {
        database.setProgress(state, sql, 0, 0);
    }

    /**
     * Check if this command has been canceled, and throw an exception if yes.
     *
     * @throws DbException if the statement has been canceled
     */
    protected void checkCanceled() {
        if (cancel) {
            cancel = false;
            throw DbException.get(ErrorCode.STATEMENT_WAS_CANCELED);
        }
    }

    @Override
    public void stop(boolean commitIfAutoCommit) {
        SessionLocal s = this.session;
        if (s.isOpen()) {
            finishIfNonTransactional();
            if (commitIfAutoCommit && isTransactional() && s.getAutoCommit()) {
                if (!s.isSingleWriter() || s.getCurrentCommand() == null) {
                    if (s.isTransactionAborted()) {
                        s.rollback();
                    } else {
                        s.commit(false);
                    }
                }
            }
        }
        if (trace.isInfoEnabled() && startTimeNanos != 0L) {
            long timeMillis = (System.nanoTime() - startTimeNanos) / 1_000_000L;
            if (timeMillis > Constants.SLOW_QUERY_LIMIT_MS) {
                trace.info("slow query: {0} ms", timeMillis);
            }
        }
    }

    /**
     * Execute a query and return the result.
     * This method prepares everything and calls {@link #query(long)} finally.
     *
     * @param maxrows the maximum number of rows to return
     * @param fetchSize ignored by local commands
     * @param scrollable if the result set must be scrollable (ignored)
     * @return the result set
     */
    @Override
    public ResultInterface executeQuery(long maxrows, int fetchSize, boolean scrollable) {
        startTimeNanos = 0L;
        long start = 0L;
        Database database = getDatabase();
        session.waitIfExclusiveModeEnabled();
        boolean callStop = true;
        session.lock();
        try {
            session.startStatementWithinTransaction(this);
            Session oldSession = session.setThreadLocalSession();
            try {
                checkTransactionNotAborted();
                while (true) {
                    database.checkPowerOff();
                    try {
                        ResultInterface result = query(maxrows);
                        callStop = !result.isLazy();
                        if (database.getMode().charPadding == CharPadding.IN_RESULT_SETS) {
                            return ResultWithPaddedStrings.get(result);
                        }
                        return result;
                    } catch (DbException e) {
                        // cannot retry some commands
                        if (!isRetryable()) {
                            this.session.markTransactionAborted();
                            throw e;
                        }
                        start = filterConcurrentUpdate(e, start);
                    } catch (OutOfMemoryError e) {
                        callStop = false;
                        this.session.markTransactionAborted();
                        // there is a serious problem:
                        // the transaction may be applied partially
                        // in this case we need to panic:
                        // close the database
                        database.shutdownImmediately();
                        throw DbException.convert(e);
                    } catch (Throwable e) {
                        this.session.markTransactionAborted();
                        throw DbException.convert(e);
                    }
                }
            } catch (DbException e) {
                DbException ex = e.addSQL(sql);
                SQLException s = ex.getSQLException();
                database.exceptionThrown(s, sql);
                if (s.getErrorCode() == ErrorCode.OUT_OF_MEMORY) {
                    callStop = false;
                    database.shutdownImmediately();
                    throw ex;
                }
                database.checkPowerOff();
                throw ex;
            } finally {
                session.resetThreadLocalSession(oldSession);
                session.endStatement(this);
                if (callStop) {
                    stop(true);
                }
            }
        } finally {
            session.unlock();
        }
    }

    @Override
    public ResultWithGeneratedKeys executeUpdate(Object generatedKeysRequest) {
        session.lock();
        try {
            session.waitIfExclusiveModeEnabled();
            return executeUpdate(generatedKeysRequest, true);
        } finally {
            session.unlock();
        }
    }

    @Override
    public BatchResult executeBatchUpdate(ArrayList<Value[]> batchParameters, Object generatedKeysRequest) {
        session.lock();
        try {
            session.waitIfExclusiveModeEnabled();
            int size = batchParameters.size();
            long[] updateCounts = new long[size];
            MergedResult generatedKeys = generatedKeysRequest != null ? new MergedResult() : null;
            ArrayList<SQLException> exceptions = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                Value[] set = batchParameters.get(i);
                ArrayList<? extends ParameterInterface> parameters = getParameters();
                for (int j = 0, l = set.length; j < l; j++) {
                    parameters.get(j).setValue(set[j], true);
                }
                long updateCount;
                try {
                    boolean isLast = (i + 1 == size);
                    ResultWithGeneratedKeys result = executeUpdate(generatedKeysRequest, isLast);
                    updateCount = result.getUpdateCount();
                    if (generatedKeys != null) {
                        ResultInterface keys = result.getGeneratedKeys();
                        if (keys != null) {
                            generatedKeys.add(keys);
                        }
                    }
                } catch (Throwable e) {
                    exceptions.add(DbException.toSQLException(e));
                    updateCount = Statement.EXECUTE_FAILED;
                }
                updateCounts[i] = updateCount;
            }
            ResultInterface keys = generatedKeys != null ? generatedKeys.getResult() : null;
            return new BatchResult(updateCounts, keys, exceptions);
        } finally {
            session.unlock();
        }
    }

    private ResultWithGeneratedKeys executeUpdate(Object generatedKeysRequest, boolean commitIfAutoCommit) {
        long start = 0;
        boolean callStop = true;
        Database database = getDatabase();
        finishIfNonTransactional();
        SessionLocal.Savepoint savepoint = this.session.trySetSavepoint();
        this.session.startStatementWithinTransaction(this);
        DbException ex = null;
        Session oldSession = session.setThreadLocalSession();
        try {
            checkTransactionNotAborted();
            while (true) {
                database.checkPowerOff();
                try {
                    return update(generatedKeysRequest);
                } catch (DbException e) {
                    SQLException se = e.getSQLException();
                    // cannot retry some commands
                    if (!isRetryable() || se instanceof SQLNonTransientException) {
                        this.session.markTransactionAborted();
                        throw e;
                    }
                    start = filterConcurrentUpdate(e, start);
                } catch (OutOfMemoryError e) {
                    this.session.markTransactionAborted();
                    callStop = false;
                    database.shutdownImmediately();
                    throw DbException.convert(e);
                } catch (Throwable e) {
                    this.session.markTransactionAborted();
                    throw DbException.convert(e);
                }
            }
        } catch (DbException e) {
            this.session.markTransactionAborted();
            DbException de = e.addSQL(sql);
            SQLException s = de.getSQLException();
            database.exceptionThrown(s, sql);
            if (s.getErrorCode() == ErrorCode.OUT_OF_MEMORY) {
                callStop = false;
                database.shutdownImmediately();
                throw de;
            }
            try {
                database.checkPowerOff();
                if (s.getErrorCode() == ErrorCode.DEADLOCK_1) {
                    session.rollback();
                } else if (savepoint != null) {
                    session.rollbackTo(savepoint);
                }
            } catch (Throwable nested) {
                de.addSuppressed(nested);
            }
            ex = de;
            throw de;
        } finally {
            session.resetThreadLocalSession(oldSession);
            try {
                session.endStatement(this);
                if (callStop) {
                    stop(commitIfAutoCommit);
                }
            } catch (Throwable nested) {
                if (ex == null) {
                    throw nested;
                } else {
                    ex.addSuppressed(nested);
                }
            }
        }
    }

    private void checkTransactionNotAborted() throws DbException {
        if (this.session.isTransactionAborted()) {
            switch (getCommandType()) {
                case CommandInterface.ROLLBACK:
                case CommandInterface.ROLLBACK_TO_SAVEPOINT:
                case CommandInterface.SHUTDOWN:
                case CommandInterface.SHUTDOWN_IMMEDIATELY:
                case CommandInterface.SHUTDOWN_COMPACT:
                case CommandInterface.SHUTDOWN_DEFRAG:
                    return;
                default:
                    throw DbException.get(ErrorCode.EXECUTE_IN_ABORTED_TRANSACTION);
            }
        }
    }

    private void finishIfNonTransactional() {
        if (!isTransactional()) {
            SessionLocal s = this.session;
            boolean autoCommit = s.getAutoCommit();
            if (s.isTransactionAborted()) {
                s.rollback();
            } else {
                s.commit(true);
            }
            if (!autoCommit && s.getAutoCommit()) {
                s.begin();
            }
        }
    }

    private long filterConcurrentUpdate(DbException e, long start) {
        int errorCode = e.getErrorCode();
        if (errorCode != ErrorCode.CONCURRENT_UPDATE_1 && errorCode != ErrorCode.ROW_NOT_FOUND_IN_PRIMARY_INDEX
                && errorCode != ErrorCode.ROW_NOT_FOUND_WHEN_DELETING_1) {
            throw e;
        }
        long now = Utils.currentNanoTime();
        if (start != 0L && now - start > session.getLockTimeout() * 1_000_000L) {
            throw DbException.get(ErrorCode.LOCK_TIMEOUT_1, e);
        }
        return start == 0L ? now : start;
    }

    @Override
    public void close() {
        canReuse = true;
    }

    @Override
    public void cancel() {
        cancel = true;
    }

    @Override
    public String toString() {
        return sql + Trace.formatParams(getParameters());
    }

    public boolean isCacheable() {
        return false;
    }

    /**
     * Whether the command is already closed (in which case it can be re-used).
     *
     * @return true if it can be re-used
     */
    public boolean canReuse() {
        return canReuse;
    }

    /**
     * The command is now re-used, therefore reset the canReuse flag, and the
     * parameter values.
     */
    public void reuse() {
        canReuse = false;
        ArrayList<? extends ParameterInterface> parameters = getParameters();
        for (ParameterInterface param : parameters) {
            param.setValue(null, true);
        }
    }

    /**
     * Collect all database objects, this command depends on
     * @return Set of dependencies
     */
    public abstract Set<DbObject> getDependencies();

    /**
     * Clear cached results of all prepared statements, which depends on a given table
     * @param reason table causing invalidation
     */
    public abstract void invalidateCachedResult(Table reason);

    /**
     * Checks if this command can be repeated on locking failure.
     *
     * @return true if this command can be repeated on locking failure
     */
    protected abstract boolean isRetryable();

    protected final Database getDatabase() {
        return session.getDatabase();
    }
}
