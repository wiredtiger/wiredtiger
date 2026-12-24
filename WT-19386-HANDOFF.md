# WT-19386: combined work and continuation handoff

Snapshot prepared on 2026-12-24. This is a work-in-progress preservation branch,
not a finished patch or a claim that the latest tree passed full validation.

## Start here

- Main ticket: [WT-19386: metadata:create omits file configuration for layered tables](https://jira.mongodb.org/browse/WT-19386).
- Related refactor: [WT-14728: Layered table creation string defined in multiple spots](https://jira.mongodb.org/browse/WT-14728).
- Original discussion: [metadata:create fix + consistency](t3-thread://v2/eb84d3f5-4695-4bca-8687-ecff2a17e094/418dc05c-9d20-4dab-b8cb-0513700ed83f).
- Original local branch: `explain-wt-19386-impact`.
- Handoff branch: `wt-19386-handoff`.
- Base commit: `f86f4b4c125a04514772f5f782749436b1a71848`.
- Original worktree: `/data/ubuntu-root/.t3/worktrees/wiredtiger/t3-9a9f4d0f-3f2c058ddc3dad4f`
  (also accessible through `/home/ubuntu/.t3/worktrees/wiredtiger/t3-9a9f4d0f-3f2c058ddc3dad4f`).

The snapshot preserves **all nine changed code/test files together**, plus this
document. The planned split into two tickets has **not** been performed. Do not
mistake the combined code for the user's latest intended WT-19386-only scope.

Read `AGENTS.md` and the applicable user rules before continuing. In particular,
do not change or assess atomic operations or lock-free synchronization. The
existing relaxed loads in `__create_layered` are untouched by this work.

## Latest user direction

The user first requested one combined fix to "make everything work consistently,"
including WT-14728. They subsequently decided to split the work:

1. Complete **WT-19386** first: metadata reporting/recreation configuration and its
   guard test, without the constituent-creation behaviour change or diagnostic
   constituent-agreement check.
2. Draft a **separate creation-path ticket** for the remaining changes, including
   the WT-14728 refactor. Show the full draft and obtain approval before filing it.
3. Leave placeholder FIXMEs and skipped test cases in the first patch where the
   second patch will complete the work.

Repeated permission prompts prevented the split from starting. The immediate
request is to preserve all code and discussion context on a remote branch so a
different session can continue. Do not start splitting while making that snapshot.

## Problem and API contract

`metadata:create` is a read-only WiredTiger cursor returning creation-compatible
configuration strings. It strips internal metadata and, where appropriate, folds
logical entries together with their backing-storage configuration. It does not
create an object, restore records, or grant access to internal objects.

The relevant metadata chains are:

```text
plain:    table:t -> colgroup:t -> file:t.wt

layered:  table:t -> colgroup:t -> layered:t -> file:t.wt_ingest
                                           -> file:t.wt_stable
```

The logical layered entry is deliberately thin. File-level settings such as page
sizes, `split_pct`, and compression are stored on constituent files. At the base
revision, `metadata:create` follows the logical chain but stops at `layered:`;
missing file settings are replaced by `WT_SESSION.create` defaults.

The ticket reproduces creation with `split_pct=88` while logical creation metadata
reports `split_pct=90`. Direct constituent metadata contains the intended value.
The initial ticket also contrasts stable's `block_manager=disagg` with the reported
default. **The final design decision is to keep reporting logical
`block_manager=default`, not to copy stable's `disagg`.** Both accepted values
select the same layered arrangement; this supersedes the initial ticket proposal
and early explanations in the discussion.

Direct `metadata:create` queries for constituent `file:` entries still describe
those individual files. The logical layered exclusions are not a global removal
of `block_manager`, `in_memory`, or other creation options.

## MongoDB consumers and impact

The discussion checked these MongoDB callers of `WiredTigerUtil::getMetadataCreate`:

- Collection and index custom statistics: look up the column group's source and
  return its creation configuration as `creationString`.
- `WiredTigerKVEngine::_rebuildIdent`, used in repair: preserve a corrupt file when
  present, read creation metadata, drop the old object, and call `session.create`
  with the returned configuration to create an **empty replacement**.
- `WiredTigerKVEngine::getKeyFormat`: identify string versus integer keys.
- A debug-build clustered-record-store key-format check and an unsupported-LSM
  error-diagnostic path.

Source references (line numbers were observed during the investigation and can
move as MongoDB master advances):

- [wiredtiger_util.cpp](https://github.com/mongodb/mongo/blob/master/src/mongo/db/storage/wiredtiger/wiredtiger_util.cpp)
- [wiredtiger_index_util.cpp](https://github.com/mongodb/mongo/blob/master/src/mongo/db/storage/wiredtiger/wiredtiger_index_util.cpp)
- [wiredtiger_record_store.cpp](https://github.com/mongodb/mongo/blob/master/src/mongo/db/storage/wiredtiger/wiredtiger_record_store.cpp)
- [repair recreation](https://github.com/mongodb/mongo/blob/master/src/mongo/db/storage/wiredtiger/wiredtiger_kv_engine.cpp#L1048-L1105)
- [key-format lookup](https://github.com/mongodb/mongo/blob/master/src/mongo/db/storage/wiredtiger/wiredtiger_kv_engine.cpp#L3136-L3141)

The demonstrated ticket impact is incorrect `creationString`, including
`jstests/noPassthrough/timeseries/index_builds/timeseries_create_index_option_defaults.js`
under `no_passthrough_disagg_override_replsets`. Recreation can lose file settings
when it trusts the returned defaults.

**Do not claim a reproduced MongoDB repair failure, data corruption, or broken
failover.** Applicability/support of the generic repair path for disaggregated
tables was not established. Later code investigation clarified that echoed
`block_manager=default,in_memory=false` does not itself choose the wrong layered
arrangement: constituent creation overrides those settings. The recreation concern
is missing user file settings, and any actual repair failure needs reproduction.

The ticket mentions `wt dump` / `wt load` as another creation-metadata consumer.
The guard test exercises direct drop/create, **not** a layered utility round trip.

## Agreed creation and reporting rules

### Supported forms

- `layered:name`: direct layered creation.
- `table:name` with `type=layered`: a table whose column-group source is layered.
- `table:name` with `block_manager=disagg` but without `type=layered`: a plain shared
  btree, **not** a layered table. It has no ingest constituent.

The investigation found MongoDB's disaggregated provider passes
`block_manager=disagg,type=layered`. Rejecting that combination would break that
caller. The two layered URI forms remain supported; no ticket specifically
removing those forms was found. WT-14728 concerns duplicated internal creation
configuration, not the two API forms. WT-18522 was identified as an already-closed
duplicate shared-metadata-enqueue cleanup.

### Logical layered settings

- `block_manager` absent, `default`, or `disagg`: accepted; the layered
  implementation chooses local ingest and disaggregated stable. The user chose
  **`default` in the logical creation report**.
- `in_memory` absent or false: accepted. The combined patch rejects true for a
  logical layered object. Whether this rejection belongs in the second ticket or
  a separate ticket remains open.
- The explicit constituent-owned exclusion list is `block_manager`, `in_memory`,
  `log`, and `disaggregated.page_log`.
- Shared file settings come from stable when present, otherwise ingest.
- The logical `log` value is disabled. Page-log reporting continues to come from
  the logical layered configuration; reading stable's page log explicitly was
  discussed but is **not** the current implementation.
- Logical entries retain higher precedence than constituent file settings.
- If neither constituent exists, report `WT_NOTFOUND` with an explanatory message,
  rather than silently report defaults.

Stripping constituent-owned settings does **not** remove those keys from the
general create-default base. The logical report still emits, for example,
`block_manager=default,in_memory=false`. This was explicitly discussed and accepted
under the implementation-decides interpretation. Do not accidentally introduce
a new public creation schema or API documentation change into the scoped fix.

## Where constituent settings are preserved

| Arrival path | Ingest | Stable |
|---|---|---|
| Create on leader | Created immediately with full settings | Created immediately with full settings |
| Create on follower or during step-down window | Created immediately with full settings | Missing until step-up |
| Checkpoint pickup/start/restart | Created lazily on first use | Metadata copied from leader with full settings |
| Step-up with missing stable | Already present | Created from queued config or derived from ingest |

The important **separate creation bug** is lazy first-use ingest: the old path
copies formats and forced ingest settings but defaults the remaining settings.
The checkpoint's stable entry already has the complete file settings. This can
make the constituents disagree after first use.

In the combined patch, first-use ingest gets stable's file settings, then applies
ingest-specific settings. If stable is missing, it uses everything recorded in the
logical layered entry, not just formats. That abnormal neither-file state still
cannot recover file settings that were never stored in the logical entry; no normal
arrival path producing that state was identified.

Do not make checkpoint pickup eagerly create every ingest table. The investigation
identified WT-17915 (lazy ingest at initial pickup) and WT-19023 (lazy ingest at
steady-state pickup), both completed, with startup/metadata-scaling motivation
including WT-17791 and WT-18610. Earlier Glean summaries cited substantial startup
cost and improvement figures; those were not independently validated benchmarks.
This branch leaves laziness intact. Added first-use metadata-read/config-merge cost
has not been benchmarked; `disagg_ingest_create_on_open_time` was suggested for
measurement.

## Design alternatives and why they were not retained

### Per-field source policy and equality checks

The user requested deliberate handling of every creation option, checking shared
values in both constituents and excluding implementation-decided settings rather
than blindly merging. The guard test categorizes every exposed create setting.
The current production read uses stable as the durable authoritative record and
ingest as fallback; the combined diagnostic check reads both when available.

An early implementation merged both constituents with stable winning. Review
pointed out that complete stable metadata shadows ingest, so the simpler
stable/ingest fallback is equivalent for the intended settings. The diagnostic
agreement check is a separate concern, not a reason to merge conflicting values.

### Storing all file settings in `layered:`

A spike expanded `layered_meta` using `file_config`, removed the lookup for new
entries, and kept a legacy fallback for older entries. It worked for both layered
URI forms and passed focused tests, but introduced:

- Larger local/shared metadata entries (roughly forty additional settings).
- Untested mixed-version and older-binary compatibility.
- Diagnostic checkpoint-pickup mismatch when a follower created the same logical
  table with settings different from the leader.

`test_layered_fast_truncate03` exposed this: leader `leaf_page_max=4096`, follower
helper default `32KB`. The expanded logical metadata made the existing pickup
comparison abort. An isolated run found it was the only failing file in that
particular broad experiment; the initial parallel crash prevented other work from
running and was not evidence of many independent failures.

The user ultimately chose **"Reading 1 is the right one"**: keep logical entries
thin, matching the existing table/column-group/file convention, and follow
constituent metadata. The schema expansion and legacy-version scenario are not in
this snapshot. No `api_data.py`, generated config schema, or public-header changes
remain.

### Input restrictions and documentation

Rejecting `block_manager=default` on layered was considered, then rejected in favor
of the implementation-decides interpretation. Restricting plain shared-btree
creation to internal-access sessions was also discussed, but is outside this work.
Approximate earlier grep counts were about 32 suite files and one csuite using
plain shared creation, and 48 files using layered plus `block_manager=disagg`;
these were classifications, not exhaustive executed compatibility tests.

The `block_manager` API description was briefly edited. The user explicitly wanted
to avoid mixing a formal API/documentation change into the fixes; it and generated
`wiredtiger.h.in` were restored. The `in_memory=true` rejection remains a real
acceptance/behaviour change despite having no retained documentation edit.

An early statement that no tests depended on table-level `in_memory=true` was
incorrect: the disagg hook had not been run. Independent review reproduced a
`test_prepare44` regression. The combined hook change leaves these tables regular
instead of converting them to layered; skipping the test alone caused teardown
problems. Related hook probes included `test_cursor25`, `test_cursor26`, and
`test_inmem03`.

## Combined code preserved in this branch

| File | Snapshot contents |
|---|---|
| `src/cursor/cur_metadata.c` | Resolve layered sources; obtain stable file settings, else ingest; explicit constituent-owned exclusions; error when neither exists; diagnostic agreement check; `_cfg` capacity assertion |
| `src/include/schema.h` | `WT_LAYERED_INGEST_CONFIG`, `WT_LAYERED_STABLE_CONFIG`, and `WT_LAYERED_CONSTITUENT_SETTINGS` |
| `src/conn/conn_layered.c` | `__wt_layered_constituent_file_config` and `__wt_layered_constituent_create_config`; step-up uses shared builder |
| `src/conn/conn_layered_ingest.c` | First-use ingest copies stable settings or available layered-entry settings; shared builder applies ingest overrides |
| `src/schema/schema_create.c` | Shared builder for ingest/stable creation; rejects `in_memory=true` on layered |
| `src/include/extern.h` | Generated declarations for new shared helpers |
| `test/suite/hooks/hook_disagg.py` | Explicit `in_memory=true` tables are not converted to layered by the hook |
| `test/suite/test_layered_schema37.py` | Consistent unquoted format expectations; abnormal missing-stable fallback case |
| `test/suite/test_layered_config17.py` | New creation-metadata contract guard, twenty scenario-expanded cases |

The builder refactor satisfies the intent of WT-14728: one builder combines input
settings with forced constituent settings, used by initial creation for both
constituents, step-up, and first-use ingest. It also fixes the observed no-config
case where the earlier merge could omit forced settings. Page-log selection itself
was deliberately left unchanged.

## Guard-test contract and independent review

`test_layered_config17.py` partitions create settings into:

- `settings`: exercise a non-default value and compare the logical layered result
  with a plain table created with the same option.
- `layered_rules`: explicit layered exceptions, with checked output rules.
- `fixed`: no alternative usable in these scenarios, with a stated reason.

`test_settings_are_listed` checks the names exposed by a plain `metadata:create`
result against the categories, including nested names. New settings must be
classified. Experimental top-level and nested schema additions were caught after
the nested-name gap was fixed; probes were removed. Whole-category exceptions
(`import`, removed LSM, tiered storage) and `fixed` entries are coverage limitations,
not full testing of every possible option value.

Covered situations include both URI forms, leader create, follower create,
checkpoint pickup before/after first use, restart, published/unpublished step-up,
step-down-window create, all settings together, scan versus search, and direct
drop/recreate. Recreation compares constituent metadata before and after, not just
whether an already-wrong report is unchanged.

Independent review validated the thin-parent/durable-stable model and prompted:

- Explicit exclusion of `log` and page log, not reliance on accidental precedence.
- Stable-first lookup without unnecessary ingest read outside diagnostics.
- Missing-constituent error and config-stack assertion.
- Stronger recreation and pickup expectations, role-transition cases, and checked
  exception rules.
- Recognition of the hook regression and first-use creation gap.

Code recognizes `index:` with a layered source, but the probe found such an index
cannot currently be created. Do not claim a tested reachable index-source case.
Unnamed `colgroup:t` behaviour was left consistent with plain-table behaviour.
An unrelated repeated-category round-trip issue (for example repeated `assert`)
was observed for plain tables too and not changed.

## Diagnostic-check risk and open decisions

The combined tree compares stripped constituent configs under `HAVE_DIAGNOSTIC`.
It can abort when a node itself created the logical table with different settings
than the leader. `test_layered_fast_truncate03` has such a helper and passed the
combined suite only because it does not query `metadata:create` on that object.

Therefore the latest split removes this check from WT-19386. The second ticket
must choose whether to:

- enforce agreement with a runtime diagnostic assertion, including the application's
  responsibility to create identically across nodes, or
- rely on creation-path regression tests without a runtime assertion.

The last recommendation was test-only; the user has not made the final call.
Preserving the assertion in this snapshot is **not** approval to ship it.

Other open decisions:

1. Put `in_memory=true` rejection in the creation ticket or its own ticket.
2. Add an actual layered `wt dump` / `wt load` test to WT-19386.
3. Validate whether placeholder `FIXME-WT-XXXXX` is accepted by dist checks; do not
   invent a Jira number or file a ticket without approval.

WT-18475's existing page-log handling difference is unrelated to these fixes and
should not be expanded into this work.

## Planned split, not yet implemented

### A. WT-19386-only patch

- Make the metadata fix self-contained in `cur_metadata.c`, using the existing
  metadata/create cursor to read constituent configuration, with a local explicit
  exclusion list. Do not depend on the new connection helpers.
- Keep stable-first lookup, ingest fallback, neither-present error, logical
  precedence, and the config-stack assertion.
- Remove the constituent-agreement assertion from this patch; leave the agreed
  placeholder at the intended check location if it belongs in the follow-up.
- Restore to the base the combined changes in `schema.h`, `conn_layered.c`,
  `schema_create.c`, `hook_disagg.py`, and `test_layered_schema37.py`; regenerate
  `extern.h` through `dist/prototypes.py` as appropriate. Preserve all combined work
  in this branch before separating it; do not discard unrelated user edits.
- In `conn_layered_ingest.c`, retain base behaviour plus a placeholder FIXME at the
  formats-only first-use creation path.
- Keep the guard test, separating `in_memory=true` rejection into a skipped case.
  Add a skipped case asserting that a checkpoint-picked-up table's first-use ingest
  has the original stable settings apart from constituent-owned differences.
- Verify failure without the metadata fix; run focused and broad suites and the
  full hook suite, then run final dist validation once.

### B. Separate creation-path ticket and patch

- Draft the ticket for user review; do not create it until the full text is approved.
- Recover the creation builder/constants and first-use ingest fix from this snapshot.
- Include schema37 changes and any accepted in-memory rejection/hook adjustment.
- Enable the two skipped guard cases and remove the associated FIXMEs.
- Resolve diagnostic assertion versus test-only explicitly before adding the check.
- Explain how it addresses WT-14728; closing or linking that Jira also needs approval.

## Verification record: do not conflate versions

These results were reported in the original discussion; no new tests were run merely
to make this handoff snapshot.

| Tree stage | Results |
|---|---|
| Earlier metadata-only iterations | Broad suite: 5,178 cases, no failures, 376 skipped; focused/repeated guard runs passed; test failed without fix |
| Parent-schema expansion experiment | Guard/focused tests passed; broad run aborted in `test_layered_fast_truncate03`; isolated run 370/371 files passed; experiment discarded |
| Combined first-use fix + diagnostics, **before** final builder and abnormal fallback changes | Broad: 5,186 cases, no failures, 376 skipped; full disagg hook excluding CI fail list: 16,777 cases, no failures, 13,554 skipped |
| Latest combined tree preserved here | 517 related cases reported passing; guard 20/20; schema37 28/28; attempted final broad/hook/dist validation interrupted |

Earlier guard version: removing the metadata fix failed 16/20 cases. Removing the
ingest fix while retaining diagnostics made the pickup case abort, demonstrating
the check fires. Repeated green runs on earlier guard iterations do not validate
the latest tree or the proposed split automatically.

Catch2, csuite, and test/format were not run for the final work. The full formatter
and validation run has not been completed since the final builder/fallback changes.
Reported local `s_all` problems were missing ruff, a venv under `tools/wt-mcp`, and
no Evergreen login; distinguish those from actual code validation failures.

## Build and test instructions

The existing build is configured with:

```text
ENABLE_PYTHON=1
HAVE_DIAGNOSTIC=1
ENABLE_ZLIB=0
ENABLE_ZSTD=0
```

From the repository root:

```bash
cmake --build build
```

From `build/`:

```bash
python3 ../test/suite/run.py -j 12 test_layered_config17
python3 ../test/suite/run.py -j 12 test_layered_schema37
```

Broad selection: `test_layered*`, `test_disagg*`, `test_verify_disagg*`,
`test_metadata*`, `test_dump*`, `test_util*`, and `test_import*`, with `-j 16`.
Previously about eight minutes. Deduplicate file selections: listing one test
twice in parallel caused an experimental crash through shared test directories.

Full hook selection: all suite `test_*.py` except
`test/suite/fail_lists/hook_disagg.fail`, as CI does; use
`--hook "disagg=(role=leader)" --timeout 1800 -j 16 -D WT_TEST_hook` from `build/`.
Previously about ten minutes. Validate exact runner invocation before restarting.

From `dist/`, run `./s_all` once after the code is finalized. It creates temporary
`dist/__wt.*` outputs that can appear as noisy zero-line changes in the UI and are
normally deleted when checks finish. No unrelated ignore-rule change was made.

## Approval and publication state

- One impact comment on WT-19386 was drafted, approved by the user, and posted
  publicly. Its full approved text is preserved below.
- No follow-up ticket, Jira links/status changes, PR, or patch build has been made
  as part of this handoff preparation.
- This snapshot does not authorize more online writes. Show the full ticket/comment
  draft, or the exact push command and target, and obtain approval as applicable.
- The configured `origin` is the **public** `wiredtiger/wiredtiger` repository.
  The handoff includes internal investigation context; its destination must be
  explicitly approved before upload. It contains no credentials or raw private-doc
  exports.

## Approved and posted WT-19386 impact comment

`metadata:create` is more than a diagnostic view of WiredTiger metadata. Its purpose
is to return a creation-compatible configuration for an object: effectively,
“what configuration should I pass to `WT_SESSION.create` to recreate this object?”
It strips internal metadata and assembles creation settings that may be spread
across the logical table, column group, and backing storage.

For layered tables, that assembly currently stops before reaching the constituent
file settings. The actual stable file can correctly have `split_pct=88` and
`block_manager=disagg`, while the returned creation configuration substitutes
`split_pct=90` and `block_manager=default`. The existing table remains correctly
configured, but the recipe returned to callers is wrong.

The impact therefore extends beyond the incorrect MongoDB `creationString` and the
failing test described above. MongoDB also has a consumer that trusts this recipe
to perform an operation:
[`WiredTigerKVEngine::_rebuildIdent`](https://github.com/mongodb/mongo/blob/master/src/mongo/db/storage/wiredtiger/wiredtiger_kv_engine.cpp#L1048-L1105),
used during repair. In simplified form, it does:

```text
config = read metadata:create for the table
drop the old object
create an empty replacement using config
```

This makes incorrect recreation metadata a potential repair issue, not just a
reporting issue. If an affected layered table reaches this path, repair could fail
during recreation or create a replacement with settings different from the
original. Repair already intentionally creates an empty replacement in this path;
the additional concern here is whether that replacement can be created with the
correct configuration.

**We still need to confirm whether this repair workflow supports layered/disaggregated
tables and whether the incorrect configuration produces an actual failure.** The
ticket currently demonstrates incorrect reporting, not a reproduced repair failure
or corruption of existing data.

Nevertheless, this is why I believe the ticket deserves **expedite** treatment: it
violates an interface contract that callers can rely on for recreation, with a
potential consequence in an already exceptional repair workflow. Fixing the
metadata assembly restores both trustworthy diagnostics and the configuration
fidelity expected by operational consumers.

---

This document is a portable, decision-focused record of the entire investigation,
including superseded approaches and corrections. For verbatim conversation and
tool activity, use the original T3 thread link above; thread history is not copied
into code comments or treated as proof of current correctness.
