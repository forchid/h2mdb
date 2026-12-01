/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */

package org.h2.storage.tx;

import org.h2.storage.StoreMap;
import org.h2.value.VersionedValue;

/**
 * This listener can be registered with the transaction to be notified of
 * every compensating change during transaction rollback.
 * Normally this is not required, if no external resources were modified,
 * because state of all transactional maps will be restored automatically.
 * Only state of external resources, possibly modified by triggers
 * need to be restored.
 */
public interface RollbackListener {

    RollbackListener NONE = (map, key, existingValue, restoredValue) -> {};

    /**
     * Notified of a single map change (add/update/remove)
     * @param map modified
     * @param key of the modified entry
     * @param existingValue value in the map (null if delete is rolled back)
     * @param restoredValue value to be restored (null if add is rolled back)
     */
    void onRollback(StoreMap<Object, VersionedValue<Object>> map, Object key,
                    VersionedValue<Object> existingValue, VersionedValue<Object> restoredValue);

}
