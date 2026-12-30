/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include <catch2/catch.hpp>
#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include "wt_internal.h"
#include "wrappers/connection_wrapper.h"

/*
 * These tests exercise the gate that decides whether a page may enter the victim cache and, if so,
 * which on-disk-format image matches the page's current block metadata.
 *
 * The gate returns a named reason rather than a bool, which is what lets these tests assert that a
 * page is rejected for the reason intended rather than for some earlier gate that happened to fire
 * first, and what lets them walk every reason without keeping a list that could fall behind the
 * enum.
 */

namespace {

/* Whether the stand-in page log reports its cache as available. */
bool cache_available = true;

WT_PAGE_HEADER *
make_dsk(uint32_t mem_size)
{
    WT_PAGE_HEADER *dsk;

    dsk = static_cast<WT_PAGE_HEADER *>(calloc(1, sizeof(WT_PAGE_HEADER)));
    REQUIRE(dsk != nullptr);
    dsk->mem_size = mem_size;
    /* A stored image always has at least one entry. */
    dsk->u.entries = 1;
    return (dsk);
}

/*
 * Minimal page-log handle: eligibility only requires that the put function pointer is non-NULL and
 * that the handle reports caching as available.
 */
int
dummy_plh_cache_put(
  WT_PAGE_LOG_HANDLE *, WT_SESSION *, uint64_t, uint64_t, WT_PAGE_LOG_PUT_ARGS *, const WT_ITEM *)
{
    return (0);
}

bool
dummy_plh_cache_available(WT_PAGE_LOG_HANDLE *, WT_SESSION *)
{
    return (cache_available);
}

/*
 * eligibility_fixture --
 *     A real connection and session, plus the smallest fabricated btree, ref and page that let us
 *     call __evict_page_victim_cache_eligible(). The connection and session are real so that the
 *     statistics the gate updates are actually allocated and can be read back; a disaggregated
 *     btree backed by a page log is not something a unit test can stand up for real, so that part
 *     of the chain is built by hand. As constructed the page is eligible, and each test mutates
 *     exactly one field.
 */
struct eligibility_fixture {
    connection_wrapper conn_wrapper;
    WT_CONNECTION_IMPL *conn;
    WT_SESSION_IMPL *session;
    WT_DATA_HANDLE *saved_dhandle;

    /* Value-initialized, so every field the gate does not care about reads as zero. */
    WT_DATA_HANDLE dhandle{};
    WT_BTREE btree{};
    WT_KEYED_ENCRYPTOR kencryptor{};
    WT_BM bm{};
    WT_BLOCK_DISAGG block_disagg{};
    WT_PAGE_LOG_HANDLE plhandle{};
    WT_REF ref{};
    WT_PAGE page{};
    WT_PAGE_DISAGG_INFO disagg_info{};
    WT_PAGE_MODIFY modify{};
    WT_PAGE_HEADER *dsk;

    eligibility_fixture()
        : conn_wrapper("WT_TEST.evict_disagg_cache_eligible", "create,statistics=(all)")
    {
        cache_available = true;
        dsk = make_dsk(4096);

        conn = conn_wrapper.get_wt_connection_impl();
        session = conn_wrapper.create_session();

        /* Wire up the page-log handle. */
        plhandle.plh_cache_put = dummy_plh_cache_put;
        plhandle.plh_cache_available = dummy_plh_cache_available;

        /* Wire up the block manager -> block disagg -> page log chain. */
        block_disagg.plhandle = &plhandle;
        bm.block = reinterpret_cast<WT_BLOCK *>(&block_disagg);

        /* Default to a valid, eligible disaggregated leaf page. */
        F_SET(&btree, WT_BTREE_DISAGGREGATED);
        btree.storage_tier = WT_BTREE_STORAGE_TIER_NONE;
        btree.bm = &bm;
        btree.dhandle = &dhandle;

        dhandle.handle = &btree;
        dhandle.checkpoint = nullptr;

        /*
         * The session belongs to the connection, which closes it. Put the fabricated handle back
         * before that happens.
         */
        saved_dhandle = session->dhandle;
        session->dhandle = &dhandle;

        F_SET(&ref, WT_REF_FLAG_LEAF);
        ref.home = reinterpret_cast<WT_PAGE *>(0x1); /* Any non-NULL value means not root. */
        ref.page = &page;

        disagg_info.block_meta.page_id = 14606;
        page.dsk = dsk;
        page.disagg_info = &disagg_info;
    }

    ~eligibility_fixture()
    {
        session->dhandle = saved_dhandle;
        free(dsk);
    }

    /* Give the page a reconciliation result, as reconciliation itself would have left it. */
    void
    set_rec_result(uint8_t rec_result, void *disk_image = nullptr)
    {
        modify = {};
        modify.rec_result = rec_result;
        if (rec_result == WT_PM_REC_REPLACE)
            modify.mod_disk_image = disk_image;
        page.modify = &modify;
    }

    WTI_EVICT_VICTIM_REASON
    check(const WT_PAGE_HEADER **diskp)
    {
        return (__ut_evict_page_victim_cache_eligible(session, &ref, diskp));
    }
};

struct cache_handle : WT_PAGE_LOG_HANDLE {
    WT_PAGE_LOG_PUT_ARGS put_args{};
    uint32_t get_flags = 0;
    uint64_t page_id = 0;
    unsigned puts = 0, hits = 0;
    std::vector<uint8_t> image;

    cache_handle() : WT_PAGE_LOG_HANDLE{}
    {
        plh_cache_available = dummy_plh_cache_available;
        plh_cache_put = [](WT_PAGE_LOG_HANDLE *handle, WT_SESSION *, uint64_t id, uint64_t,
                          WT_PAGE_LOG_PUT_ARGS *args, const WT_ITEM *buf) {
            auto *cache = static_cast<cache_handle *>(handle);
            cache->put_args = *args;
            cache->page_id = id;
            ++cache->puts;
            const auto *data = static_cast<const uint8_t *>(buf->data);
            cache->image.assign(data, data + buf->size);
            return (0);
        };
        plh_get = [](WT_PAGE_LOG_HANDLE *handle, WT_SESSION *, uint64_t id, uint64_t,
                    WT_PAGE_LOG_GET_ARGS *args, WT_ITEM *results, uint32_t *count) {
            auto *cache = static_cast<cache_handle *>(handle);
            cache->get_flags = args->flags;
            if (id != cache->page_id || args->lsn != cache->put_args.lsn || cache->image.empty())
                return (WT_NOTFOUND);
            ++cache->hits;
            results[0].data = cache->image.data();
            results[0].size = cache->image.size();
            args->backlink_lsn = cache->put_args.backlink_lsn;
            args->base_lsn = cache->put_args.base_lsn;
            args->delta_count = cache->put_args.delta_count;
            *count = 1;
            return (0);
        };
    }
};

/*
 * Mutate an otherwise-eligible fixture so the gate returns exactly this reason.
 *
 * This switch has no default label. The build turns an unhandled enumerator into an error on both
 * toolchains, so adding a reason to WTI_EVICT_VICTIM_REASON fails the build here until somebody
 * writes the state that provokes it. Because the test below walks the reasons by counting up to
 * WTI_EVICT_VICTIM_COUNT rather than from a list kept in this file, the new reason is then
 * exercised automatically. That is the whole drift guard: a gate cannot be added to the eligibility
 * check and left untested.
 */
void
provoke(eligibility_fixture &f, WTI_EVICT_VICTIM_REASON reason)
{
    switch (reason) {
    case WTI_EVICT_VICTIM_OK:
        /* The fixture is eligible as constructed. */
        break;
    case WTI_EVICT_VICTIM_NOT_DISAGG:
        F_CLR(&f.btree, WT_BTREE_DISAGGREGATED);
        break;
    case WTI_EVICT_VICTIM_CHECKPOINT_CURSOR:
        f.dhandle.checkpoint = "test_checkpoint";
        break;
    case WTI_EVICT_VICTIM_NO_BLOCK_MANAGER:
        f.btree.bm = nullptr;
        break;
    case WTI_EVICT_VICTIM_NO_PAGE_LOG:
        f.block_disagg.plhandle = nullptr;
        break;
    case WTI_EVICT_VICTIM_CACHE_UNAVAILABLE:
        /*
         * Unlike every other reason here this one is a property of the page log's current state,
         * not of the page: the same page is rejected now and admitted once capacity frees up.
         */
        cache_available = false;
        break;
    case WTI_EVICT_VICTIM_NOT_LEAF:
        F_CLR(&f.ref, WT_REF_FLAG_LEAF);
        F_SET(&f.ref, WT_REF_FLAG_INTERNAL);
        break;
    case WTI_EVICT_VICTIM_NO_DISAGG_INFO:
        f.page.disagg_info = nullptr;
        break;
    case WTI_EVICT_VICTIM_NO_IMAGE:
        /* A split leaves no single image that could stand for the page. */
        f.set_rec_result(WT_PM_REC_MULTIBLOCK);
        break;
    case WTI_EVICT_VICTIM_INVALID_PAGE_ID:
        f.disagg_info.block_meta.page_id = WT_BLOCK_INVALID_PAGE_ID;
        break;
    case WTI_EVICT_VICTIM_ROOT:
        f.ref.home = nullptr;
        break;
    case WTI_EVICT_VICTIM_WONT_NEED:
        F_SET_ATOMIC_16(&f.page, WT_PAGE_READ_WONT_NEED);
        f.page.read_gen = WT_READGEN_WONT_NEED;
        break;
    case WTI_EVICT_VICTIM_ENCRYPTED:
        f.btree.kencryptor = &f.kencryptor;
        break;
    case WTI_EVICT_VICTIM_COUNT:
        /* Not a reason; the loop below never reaches it. */
        REQUIRE(false);
        break;
    }
}

} // namespace

TEST_CASE("Victim cache eligibility: every reason is produced by exactly its own state",
  "[evict][disagg_cache]")
{
    /*
     * Counting to WTI_EVICT_VICTIM_COUNT rather than listing the reasons is deliberate: a reason
     * added to the enum is walked here without anybody remembering to add it.
     */
    for (int i = 0; i < WTI_EVICT_VICTIM_COUNT; i++) {
        auto expected = static_cast<WTI_EVICT_VICTIM_REASON>(i);

        eligibility_fixture f;
        provoke(f, expected);

        /* Pre-seed with a non-NULL image: a rejection must clear it, not leave it alone. */
        const WT_PAGE_HEADER *disk_image = f.dsk;
        WTI_EVICT_VICTIM_REASON reason = f.check(&disk_image);

        INFO("reason " << i << ": " << __ut_evict_page_victim_cache_reason_str(expected));

        /*
         * Equality, not merely "rejected": each single-field mutation must trip its own gate and no
         * earlier one, which pins the order the gates run in as well as the gates themselves.
         */
        REQUIRE(reason == expected);

        if (expected == WTI_EVICT_VICTIM_OK)
            REQUIRE(disk_image == f.dsk);
        else
            REQUIRE(disk_image == nullptr);
    }
}

TEST_CASE("Victim cache eligibility: a dirty page that was never reconciled is eligible",
  "[evict][disagg_cache]")
{
    /*
     * The gate used to reject any page that was still dirty. Nothing about a dirty page makes its
     * own image disagree with its block metadata until a reconciliation has run, so it is
     * cacheable; this is the behavior change with the widest reach and it is pinned here.
     */
    eligibility_fixture f;
    f.set_rec_result(0);

    const WT_PAGE_HEADER *disk_image = nullptr;
    REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_OK);
    REQUIRE(disk_image == f.dsk);
}

TEST_CASE("Victim cache eligibility: a retained replacement image is used, not the page's own",
  "[evict][disagg_cache]")
{
    /*
     * The gate resolves the image rather than handing back page->dsk. Using the page's own image
     * here would publish stale content under the block metadata's newer identity, which is the
     * stale-image bug this gate was reworked to prevent.
     */
    eligibility_fixture f;
    WT_PAGE_HEADER *new_dsk = make_dsk(6144);
    f.set_rec_result(WT_PM_REC_REPLACE, new_dsk);

    const WT_PAGE_HEADER *disk_image = nullptr;
    REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_OK);
    REQUIRE(disk_image == reinterpret_cast<const WT_PAGE_HEADER *>(new_dsk));
    REQUIRE(disk_image != f.dsk);

    free(new_dsk);
}

TEST_CASE("Victim cache eligibility: a replacement that retained no image is rejected",
  "[evict][disagg_cache]")
{
    /*
     * Written to storage, image not retained. The gate used to accept this page and cache
     * page->dsk, which no longer describes it.
     */
    eligibility_fixture f;
    f.set_rec_result(WT_PM_REC_REPLACE, nullptr);

    const WT_PAGE_HEADER *disk_image = f.dsk;
    REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_NO_IMAGE);
    REQUIRE(disk_image == nullptr);
}

TEST_CASE(
  "Victim cache eligibility: the image must match the backing generation", "[evict][disagg_cache]")
{
    eligibility_fixture f;
    f.dsk->write_gen = 10;
    f.set_rec_result(0);
    f.modify.rec_write_gen = 20;

    WT_PAGE_HEADER replacement{};
    replacement.write_gen = 20;
    replacement.u.entries = 1;
    const WT_PAGE_HEADER *disk_image = f.dsk;

    SECTION("The original image predates a write")
    {
        REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_NO_IMAGE);
        REQUIRE(disk_image == nullptr);
    }
    SECTION("A retained replacement matches the write")
    {
        f.modify.rec_result = WT_PM_REC_REPLACE;
        f.modify.mod_disk_image = &replacement;
        REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_OK);
        REQUIRE(disk_image == &replacement);
    }
    SECTION("A retained replacement has an orphaned generation")
    {
        replacement.write_gen = 30;
        f.modify.rec_result = WT_PM_REC_REPLACE;
        f.modify.mod_disk_image = &replacement;
        REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_NO_IMAGE);
        REQUIRE(disk_image == nullptr);
    }
}

TEST_CASE("Victim cache eligibility: a cold page is eligible", "[evict][disagg_cache]")
{
    eligibility_fixture f;
    f.btree.storage_tier = WT_BTREE_STORAGE_TIER_COLD;

    const WT_PAGE_HEADER *disk_image = nullptr;
    REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_OK);
    REQUIRE(disk_image == f.dsk);
}

TEST_CASE("Victim cache insertion and reads retain the storage tier", "[evict][disagg_cache]")
{
    const bool cold = GENERATE(false, true);
    const bool compressed = GENERATE(false, true);
    CAPTURE(cold, compressed);

    eligibility_fixture f;
    cache_handle cache;
    f.block_disagg.plhandle = &cache;
    f.block_disagg.name = "victim_cache_storage_tier";
    f.block_disagg.tableid = 42;
    f.btree.storage_tier = cold ? WT_BTREE_STORAGE_TIER_COLD : WT_BTREE_STORAGE_TIER_NONE;
    f.btree.allocsize = 512;
    f.bm.write_size = [](WT_BM *, WT_SESSION_IMPL *, size_t *) { return (0); };

    /* A one-byte encoding makes the compression scenario independent of optional extensions. */
    WT_COMPRESSOR compressor{};
    compressor.compress = [](WT_COMPRESSOR *, WT_SESSION *, uint8_t *src, size_t, uint8_t *dst,
                            size_t, size_t *result_len, int *failed) {
        dst[0] = src[0];
        *result_len = 1;
        *failed = 0;
        return (0);
    };
    if (compressed)
        f.btree.compressor = &compressor;

    free(f.dsk);
    f.dsk = static_cast<WT_PAGE_HEADER *>(calloc(1, 4096));
    REQUIRE(f.dsk != nullptr);
    f.page.dsk = f.dsk;
    f.dsk->mem_size = 4096;
    f.dsk->u.entries = 1;
    auto *header = static_cast<WT_BLOCK_DISAGG_HEADER *>(WT_BLOCK_HEADER_REF(f.dsk));
    header->magic = WT_BLOCK_DISAGG_MAGIC_BASE;
    header->version = WT_BLOCK_DISAGG_VERSION;
    header->compatible_version = WT_BLOCK_DISAGG_COMPATIBLE_VERSION;
    header->combined_header_size = WT_BLOCK_DISAGG_HEADER_WRITE_COMBINED_SIZE;

    WT_PAGE_BLOCK_META &meta = f.disagg_info.block_meta;
    meta.disagg_lsn = 100;
    meta.checksum = 0x1234;
    __ut_evict_page_victim_cache(f.session, &f.ref);
    REQUIRE(cache.puts == 1);
    REQUIRE(F_ISSET(&cache.put_args, WT_PAGE_LOG_COLD) == cold);
    REQUIRE(F_ISSET(&cache.put_args, WT_PAGE_LOG_COMPRESSED) == compressed);
    REQUIRE_FALSE(F_ISSET(&cache.put_args, WT_PAGE_LOG_DELTA));

    WT_BLOCK_DISAGG_ADDRESS_COOKIE cookie{};
    cookie.page_id = meta.page_id;
    cookie.lsn = meta.disagg_lsn;
    cookie.size = f.dsk->mem_size;
    cookie.checksum = meta.checksum;
    uint8_t addr[WT_ADDR_MAX_COOKIE];
    uint8_t *end = addr;
    REQUIRE(__wti_block_disagg_addr_pack(f.session, &end, &cookie) == 0);
    WT_PAGE_BLOCK_META read_meta{};
    WT_ITEM results[WT_DELTA_LIMIT + 1]{};
    u_int count = WT_DELTA_LIMIT + 1;
    REQUIRE(__wti_block_disagg_read_multiple(&f.bm, f.session, &read_meta, addr,
              static_cast<size_t>(end - addr), results, &count) == 0);
    REQUIRE(cache.hits == 1);
    REQUIRE(count == 1);
    REQUIRE(FLD_ISSET(cache.get_flags, WT_PAGE_LOG_COLD) == cold);
    header = static_cast<WT_BLOCK_DISAGG_HEADER *>(WT_BLOCK_HEADER_REF(results[0].data));
    REQUIRE(F_ISSET(header, WT_BLOCK_DISAGG_MODIFIED));
    REQUIRE(F_ISSET(header, WT_BLOCK_DISAGG_COMPRESSED) == compressed);
}

TEST_CASE("Victim cache eligibility: a page marked wont need by cache pressure stays cacheable",
  "[evict][disagg_cache]")
{
    /*
     * While the cache is over the eviction trigger, ordinary reads mark pages as wont need. That is
     * a statement about cache pressure, not about the page, and must not keep the page out of the
     * victim cache: it is exactly then that a victim cache hit saves a read.
     */
    eligibility_fixture f;
    f.page.read_gen = WT_READGEN_WONT_NEED;

    const WT_PAGE_HEADER *disk_image = f.dsk;
    REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_OK);
    REQUIRE(disk_image == f.dsk);
}

TEST_CASE("Victim cache eligibility: an explicitly re-read wont-need page is cacheable again",
  "[evict][disagg_cache]")
{
    /*
     * A later read that needs the page moves its read generation off wont need; the flag records
     * only how the page was first read, so the eviction generation decides.
     */
    eligibility_fixture f;
    F_SET_ATOMIC_16(&f.page, WT_PAGE_READ_WONT_NEED);
    f.page.read_gen = WT_READGEN_START_VALUE + 1;

    const WT_PAGE_HEADER *disk_image = f.dsk;
    REQUIRE(f.check(&disk_image) == WTI_EVICT_VICTIM_OK);
    REQUIRE(disk_image == f.dsk);
}

TEST_CASE(
  "Victim cache eligibility: every reason has a distinct description", "[evict][disagg_cache]")
{
    /*
     * The descriptions are what a verbose log shows, so a reason that was added to the enum but
     * given no wording of its own would read as another reason's.
     */
    std::vector<std::string> seen;

    for (int i = 0; i < WTI_EVICT_VICTIM_COUNT; i++) {
        std::string description =
          __ut_evict_page_victim_cache_reason_str(static_cast<WTI_EVICT_VICTIM_REASON>(i));

        INFO("reason " << i << ": " << description);
        REQUIRE(description != "unknown");
        REQUIRE(std::find(seen.begin(), seen.end(), description) == seen.end());

        seen.push_back(description);
    }
}
