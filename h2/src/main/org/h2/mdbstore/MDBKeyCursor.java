/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.mdbstore;

import java.util.Iterator;

/**
 * A cursor to iterate over keys in ascending or descending order.
 *
 * @param <K> the key type
 */
public interface MDBKeyCursor<K> extends Iterator<K>, AutoCloseable {

    @Override
    void close();

}
