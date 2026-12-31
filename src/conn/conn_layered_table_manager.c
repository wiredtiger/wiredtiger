/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include "wt_internal.h"

/*
 * __wti_layered_table_manager_init --
 *     Initialize the layered table manager.
 */
int
__wti_layered_table_manager_init(WT_SESSION_IMPL *session)
{
    WT_DECL_RET;
    WT_LAYERED_TABLE_MANAGER *manager = &S2C(session)->layered_table_manager;

    WT_ASSERT_ALWAYS(session, manager->map == NULL && manager->map_locks == NULL,
      "Layered table manager initialization conflict");
    WT_ERR(__wt_calloc_def(session, WT_LAYERED_TABLE_MAP_BUCKETS, &manager->map));
    WT_ERR(__wt_calloc_def(session, WT_LAYERED_TABLE_MAP_BUCKETS, &manager->map_locks));
    for (size_t i = 0; i < WT_LAYERED_TABLE_MAP_BUCKETS; ++i) {
        LIST_INIT(&manager->map[i]);
        WT_ERR(__wt_spin_init(session, &manager->map_locks[i], "layered table map"));
    }
    return (0);

err:
    __wti_layered_table_manager_destroy(session);
    return (ret);
}

/*
 * __wti_layered_table_manager_destroy --
 *     Destroy the layered table manager.
 */
void
__wti_layered_table_manager_destroy(WT_SESSION_IMPL *session)
{
    WT_CONNECTION_IMPL *conn = S2C(session);
    WT_LAYERED_TABLE_MANAGER *manager = &conn->layered_table_manager;
    WT_LAYERED_TABLE_MAP_ENTRY *entry;
    uint64_t leaked_entries = 0;
    uint32_t first_btree_id = 0;
    bool check_leaks = !F_ISSET_ATOMIC_32(conn, WT_CONN_PANIC | WT_CONN_LEAK_MEMORY);

    if (manager->map != NULL)
        for (size_t i = 0; i < WT_LAYERED_TABLE_MAP_BUCKETS; ++i)
            while ((entry = LIST_FIRST(&manager->map[i])) != NULL) {
                if (leaked_entries == 0)
                    first_btree_id = entry->btree_id;
                ++leaked_entries;
                if (check_leaks)
                    __wt_verbose_debug1(session, WT_VERB_LAYERED,
                      "layered table map: btree ID %" PRIu32 " still mapped at close with %" PRIu32
                      " references",
                      entry->btree_id, entry->ref_count);
                LIST_REMOVE(entry, q);
                __wt_free(session, entry);
            }
    if (manager->map_locks != NULL)
        for (size_t i = 0; i < WT_LAYERED_TABLE_MAP_BUCKETS; ++i)
            __wt_spin_destroy(session, &manager->map_locks[i]);
    __wt_free(session, manager->map);
    __wt_free(session, manager->map_locks);

    if (leaked_entries != 0 && check_leaks)
        __wt_errx(session,
          "layered table map: %" PRIu64 " btree IDs still mapped at close, first %" PRIu32,
          leaked_entries, first_btree_id);
}

/*
 * __layered_table_map_bucket --
 *     Return the map bucket for a btree ID.
 */
static size_t
__layered_table_map_bucket(WT_SESSION_IMPL *session, uint32_t btree_id)
{
    WT_ASSERT(session, S2C(session)->layered_table_manager.map != NULL);

    return (__wt_hash_city64(&btree_id, sizeof(btree_id)) % WT_LAYERED_TABLE_MAP_BUCKETS);
}

/*
 * __layered_table_map_bucket_lock --
 *     Return the lock that protects a map bucket.
 */
static WT_SPINLOCK *
__layered_table_map_bucket_lock(WT_SESSION_IMPL *session, size_t bucket)
{
    return (&S2C(session)->layered_table_manager.map_locks[bucket]);
}

/*
 * __layered_table_map_find --
 *     Return the entry for a btree ID from a locked bucket, or NULL if the ID isn't mapped.
 */
static WT_LAYERED_TABLE_MAP_ENTRY *
__layered_table_map_find(WT_SESSION_IMPL *session, size_t bucket, uint32_t btree_id)
{
    WT_LAYERED_TABLE_MAP_ENTRY *entry;

    WT_ASSERT_SPINLOCK_OWNED(session, __layered_table_map_bucket_lock(session, bucket));

    LIST_FOREACH (entry, &S2C(session)->layered_table_manager.map[bucket], q)
        if (entry->btree_id == btree_id)
            return (entry);
    return (NULL);
}

/*
 * __wt_layered_table_map_add --
 *     Take a reference to a constituent btree ID, adding it to the map on the first reference.
 */
int
__wt_layered_table_map_add(
  WT_SESSION_IMPL *session, uint32_t btree_id, WT_DATA_HANDLE *layered_dhandle)
{
    WT_LAYERED_TABLE_MAP_ENTRY *entry, *new_entry;
    WT_SPINLOCK *lock;
    size_t bucket;

    WT_ASSERT(session, layered_dhandle->type == WT_DHANDLE_TYPE_LAYERED);
    WT_ASSERT(session,
      WT_BTREE_ID_NAMESPACE_ID(btree_id) == WT_BTREE_ID_NAMESPACE_LOCAL ||
        WT_BTREE_ID_NAMESPACE_ID(btree_id) == WT_BTREE_ID_NAMESPACE_SHARED);

    WT_RET(__wt_calloc_one(session, &new_entry));
    new_entry->btree_id = btree_id;
    new_entry->layered_dhandle = layered_dhandle;
    new_entry->ref_count = 1;

    bucket = __layered_table_map_bucket(session, btree_id);
    lock = __layered_table_map_bucket_lock(session, bucket);
    __wt_spin_lock(session, lock);
    if ((entry = __layered_table_map_find(session, bucket, btree_id)) != NULL) {
        WT_ASSERT(session, entry->layered_dhandle == layered_dhandle);
        ++entry->ref_count;
    } else {
        LIST_INSERT_HEAD(&S2C(session)->layered_table_manager.map[bucket], new_entry, q);
        new_entry = NULL;
    }
    __wt_spin_unlock(session, lock);

    __wt_free(session, new_entry);
    return (0);
}

/*
 * __wt_layered_table_map_remove --
 *     Drop a reference to a constituent btree ID, removing it from the map on the last reference.
 */
void
__wt_layered_table_map_remove(WT_SESSION_IMPL *session, uint32_t btree_id)
{
    WT_LAYERED_TABLE_MAP_ENTRY *entry;
    WT_SPINLOCK *lock;
    size_t bucket;

    bucket = __layered_table_map_bucket(session, btree_id);
    lock = __layered_table_map_bucket_lock(session, bucket);
    __wt_spin_lock(session, lock);
    entry = __layered_table_map_find(session, bucket, btree_id);
    WT_ASSERT(session, entry != NULL && entry->ref_count > 0);
    if (--entry->ref_count == 0)
        LIST_REMOVE(entry, q);
    else
        entry = NULL;
    __wt_spin_unlock(session, lock);

    __wt_free(session, entry);
}

/*
 * __wt_layered_table_map_lookup --
 *     Return the layered table handle for a constituent btree ID. The map does not pin the handle.
 */
int
__wt_layered_table_map_lookup(
  WT_SESSION_IMPL *session, uint32_t btree_id, WT_DATA_HANDLE **layered_dhandlep)
{
    WT_DECL_RET;
    WT_LAYERED_TABLE_MAP_ENTRY *entry;
    WT_SPINLOCK *lock;
    size_t bucket;

    *layered_dhandlep = NULL;

    bucket = __layered_table_map_bucket(session, btree_id);
    lock = __layered_table_map_bucket_lock(session, bucket);
    __wt_spin_lock(session, lock);
    if ((entry = __layered_table_map_find(session, bucket, btree_id)) != NULL)
        *layered_dhandlep = entry->layered_dhandle;
    else
        ret = WT_NOTFOUND;
    __wt_spin_unlock(session, lock);

    return (ret);
}
