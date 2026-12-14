/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#pragma once

/* FIXME: Move all generation functions into one file. */

/*
 * __wt_gen --
 *     Return the resource's generation. Sequentially consistent, as required by the publish and
 *     re-check when entering a generation and by the scans of the session generations.
 */
static WT_INLINE uint64_t
__wt_gen(WT_SESSION_IMPL *session, int which)
{
    return (__wt_atomic_load_uint64_v(&S2C(session)->generations[which]));
}

/*
 * __wt_gen_next --
 *     Switch the resource to its next generation.
 */
static WT_INLINE void
__wt_gen_next(WT_SESSION_IMPL *session, int which, uint64_t *genp)
{
    uint64_t gen;

    gen = __wt_atomic_add_uint64_v(&S2C(session)->generations[which], 1);
    if (genp != NULL)
        *genp = gen;
}

/*
 * __wt_gen_advance --
 *     Advance the resource's generation to a caller-supplied value, for resources whose generation
 *     is an externally assigned sequence rather than a counter. Only ever moves forward; racing
 *     advances resolve to the maximum.
 */
static WT_INLINE void
__wt_gen_advance(WT_SESSION_IMPL *session, int which, uint64_t gen)
{
    uint64_t old;

    do {
        old = __wt_gen(session, which);
    } while (old < gen && !__wt_atomic_cas_uint64_v(&S2C(session)->generations[which], old, gen));
}

/*
 * __wt_session_gen --
 *     Return the thread's resource generation.
 */
static WT_INLINE uint64_t
__wt_session_gen(WT_SESSION_IMPL *session, int which)
{
    return (__wt_atomic_load_uint64_v_relaxed(&session->generations[which]));
}
