/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.storage.db;

import org.h2.engine.SessionLocal;

public interface SessionBindable {

    boolean isBound(SessionLocal session);

    void bindSession(SessionLocal session);

    void unbindSession(SessionLocal session);

}
