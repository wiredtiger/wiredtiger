/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include <catch2/catch.hpp>

#include "wt_internal.h"
#include "wrappers/mock_session.h"

/*
 * test_layered_table_map.cpp
 *
 * The layered table manager maps each constituent btree ID to its layered table handle, and keeps
 * the ID mapped until the last btree structure with that ID is removed.
 */

namespace {

uint32_t
local_id(uint32_t base_id)
{
    return (WT_BTREE_ID_NAMESPACED(base_id, WT_BTREE_ID_NAMESPACE_LOCAL));
}

uint32_t
shared_id(uint32_t base_id)
{
    return (WT_BTREE_ID_NAMESPACED(base_id, WT_BTREE_ID_NAMESPACE_SHARED));
}

class layered_table_map_fixture {
public:
    layered_table_map_fixture()
    {
        table_a.type = WT_DHANDLE_TYPE_LAYERED;
        table_b.type = WT_DHANDLE_TYPE_LAYERED;
        REQUIRE(__wti_layered_table_manager_init(session) == 0);
    }

    ~layered_table_map_fixture()
    {
        __wti_layered_table_manager_destroy(session);
    }

    const std::string &
    last_message()
    {
        return (_mock->get_last_message());
    }

    /* Return the layered table handle mapped to a btree ID, or nullptr if the ID isn't mapped. */
    WT_DATA_HANDLE *
    lookup(uint32_t btree_id)
    {
        WT_DATA_HANDLE *dhandle = &table_a;
        const int ret = __wt_layered_table_map_lookup(session, btree_id, &dhandle);
        REQUIRE((ret == 0 || ret == WT_NOTFOUND));
        REQUIRE((ret == 0) == (dhandle != nullptr));
        return (dhandle);
    }

private:
    std::shared_ptr<mock_session> _mock{mock_session::build_test_mock_session()};

protected:
    WT_SESSION_IMPL *session{_mock->get_wt_session_impl()};
    WT_DATA_HANDLE table_a{};
    WT_DATA_HANDLE table_b{};
};

} // namespace

TEST_CASE_METHOD(
  layered_table_map_fixture, "Layered table map: an empty map has no IDs", "[layered_table_map]")
{
    REQUIRE(lookup(local_id(1)) == nullptr);
    REQUIRE(lookup(shared_id(1)) == nullptr);
}

TEST_CASE_METHOD(layered_table_map_fixture,
  "Layered table map: the same base ID in both namespaces maps independently",
  "[layered_table_map]")
{
    REQUIRE(__wt_layered_table_map_add(session, local_id(5), &table_a) == 0);
    REQUIRE(__wt_layered_table_map_add(session, shared_id(5), &table_b) == 0);
    REQUIRE(lookup(local_id(5)) == &table_a);
    REQUIRE(lookup(shared_id(5)) == &table_b);

    __wt_layered_table_map_remove(session, local_id(5));
    REQUIRE(lookup(local_id(5)) == nullptr);
    REQUIRE(lookup(shared_id(5)) == &table_b);

    __wt_layered_table_map_remove(session, shared_id(5));
    REQUIRE(lookup(shared_id(5)) == nullptr);
}

TEST_CASE_METHOD(layered_table_map_fixture,
  "Layered table map: an ID stays mapped until its last btree is removed", "[layered_table_map]")
{
    const uint32_t btree_id = shared_id(7);

    for (int i = 0; i < 3; ++i)
        REQUIRE(__wt_layered_table_map_add(session, btree_id, &table_a) == 0);

    __wt_layered_table_map_remove(session, btree_id);
    __wt_layered_table_map_remove(session, btree_id);
    REQUIRE(lookup(btree_id) == &table_a);

    __wt_layered_table_map_remove(session, btree_id);
    REQUIRE(lookup(btree_id) == nullptr);

    /* The ID can be mapped again once it is gone. */
    REQUIRE(__wt_layered_table_map_add(session, btree_id, &table_b) == 0);
    REQUIRE(lookup(btree_id) == &table_b);
    __wt_layered_table_map_remove(session, btree_id);
}

TEST_CASE_METHOD(layered_table_map_fixture,
  "Layered table map: IDs that share buckets are found and removed individually",
  "[layered_table_map]")
{
    /* More IDs than buckets, so buckets hold several IDs. */
    const uint32_t base_ids = 4 * WT_LAYERED_TABLE_MAP_BUCKETS;
    auto table_for = [&](uint32_t base_id) { return (base_id % 2 == 0 ? &table_a : &table_b); };

    for (uint32_t base_id = 1; base_id <= base_ids; ++base_id) {
        REQUIRE(__wt_layered_table_map_add(session, local_id(base_id), table_for(base_id)) == 0);
        REQUIRE(__wt_layered_table_map_add(session, shared_id(base_id), table_for(base_id)) == 0);
    }

    /* Remove every other base ID in the local namespace only. */
    for (uint32_t base_id = 1; base_id <= base_ids; base_id += 2)
        __wt_layered_table_map_remove(session, local_id(base_id));

    for (uint32_t base_id = 1; base_id <= base_ids; ++base_id) {
        REQUIRE(lookup(local_id(base_id)) == (base_id % 2 == 1 ? nullptr : table_for(base_id)));
        REQUIRE(lookup(shared_id(base_id)) == table_for(base_id));
    }

    for (uint32_t base_id = 1; base_id <= base_ids; ++base_id) {
        if (base_id % 2 == 0)
            __wt_layered_table_map_remove(session, local_id(base_id));
        __wt_layered_table_map_remove(session, shared_id(base_id));
    }
    for (uint32_t base_id = 1; base_id <= base_ids; ++base_id) {
        REQUIRE(lookup(local_id(base_id)) == nullptr);
        REQUIRE(lookup(shared_id(base_id)) == nullptr);
    }
}

TEST_CASE_METHOD(layered_table_map_fixture,
  "Layered table map: destroying the manager reports and frees IDs that are still mapped",
  "[layered_table_map]")
{
    REQUIRE(__wt_layered_table_map_add(session, local_id(3), &table_a) == 0);
    REQUIRE(__wt_layered_table_map_add(session, shared_id(3), &table_a) == 0);
    REQUIRE(__wt_layered_table_map_add(session, shared_id(3), &table_a) == 0);

    __wti_layered_table_manager_destroy(session);
    REQUIRE(last_message().find("2 btree IDs still mapped at close") != std::string::npos);
    REQUIRE(S2C(session)->layered_table_manager.map == nullptr);
    REQUIRE(S2C(session)->layered_table_manager.map_locks == nullptr);
}
