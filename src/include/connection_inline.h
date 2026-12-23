/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#pragma once

/*
 * __wt_conn_is_leader --
 *     Return whether the node currently has the disaggregated leader role. The acquire load pairs
 *     with the release store that publishes a role change.
 */
static WT_INLINE bool
__wt_conn_is_leader(WT_CONNECTION_IMPL *conn)
{
    return (__wt_atomic_load_bool_acquire(&conn->layered_table_manager.leader));
}
