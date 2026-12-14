# Shared Account Concurrency

Shared concurrency lets several accounts spend **one** concurrency budget. It is
the alternative to the default *independent* mode, where every account has its own
`concurrency` limit.

- **Independent mode** (default): an account admits at most `concurrency`
  in-flight requests, counted in `concurrency:account:{id}`.
- **Shared mode**: accounts tagged with the same group admit at most
  `shared_concurrency_limit` requests **in total**, counted in
  `concurrency:shared:{group}`.

The two modes are exclusive. In shared mode the account's own `concurrency`
column and `load_factor` no longer take part in scheduling.

## Configuration

Shared mode is stored in the account `extra` JSONB:

| Key | Type | Meaning |
| --- | --- | --- |
| `shared_concurrency_group` | string | Group name. `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`. |
| `shared_concurrency_limit` | integer | Group limit, `1..10000`. |

Write contract (validated by the service on every write path: create, update,
bulk update, batch create, import, OAuth re-authorization):

- Non-empty group **and** a valid limit: shared mode is ON.
- Group set to the empty string `""`: shared mode is explicitly turned **OFF**
  (both keys are removed, including on the JSONB key-merge paths used by bulk
  update and re-authorization).
- Group absent: shared mode is left untouched. A `shared_concurrency_limit`
  without a group is rejected with HTTP 400: on the JSONB key-merge paths
  (bulk update, re-authorization) it would otherwise overwrite the limit of
  the group an account already belongs to and skip every check below.
- Anything else (group without a limit, limit of `0`, malformed group name)
  is rejected with HTTP 400.

**All accounts in one group must use the same limit.** The slot is acquired with
the limit of the account the request was scheduled on; a mismatch would make the
effective group limit depend on which member served the request. Writes that
disagree with existing members are rejected with
`INCONSISTENT_SHARED_CONCURRENCY_LIMIT` naming the conflicting account.

Group names are a global namespace: they are not scoped by platform or by account
group, so two unrelated account pools must not share a name.

## How it works

| Redis key | Purpose |
| --- | --- |
| `concurrency:shared:{group}` | ZSET of in-flight request IDs (the shared slot). |
| `concurrency:live:shared:{group}` | Realtime (live) leases; counted toward the group limit. |
| `wait:shared:{group}` | Requests queued for the group (bounded by the group's `MaxWaiting`). |
| `concurrency:shared_slot_index` | Active index of groups; drives startup and periodic cleanup. |

- Acquisition is atomic (Lua). A group admits at most `limit` requests, where
  regular slots and live leases are added together.
- Requests that cannot get a slot queue per account as before; the queue depth is
  also tracked per group so that scheduling sees how loaded a group really is and
  `MaxWaiting` applies to the whole group.
- Load balancing divides the group's occupancy by the group limit, so every
  member reports the same load.
- The upstream connection pool of a shared account is sized by the group limit,
  not by the per-account `concurrency`.
- Stale slots of a crashed process are removed at startup and by the periodic
  cleanup, exactly like per-account slots.

Session limits, user and API-key concurrency limits, and rate limits are **not**
shared; they still apply per account / per subject.

Spark shadow accounts inherit the shared group of their parent when they are
created. Later changes to the parent are not propagated to existing shadows.

## Admin UI

- **Create / Edit account**: enable *Shared concurrency*, then set the group and
  the limit. The per-account concurrency input is disabled while shared mode is on.
- **Bulk edit**: apply a group and limit to the selected accounts. To turn shared
  mode off in bulk, enable the option and leave the group empty.

## Operational notes

- Turning shared mode off for an account moves its future requests back to the
  per-account slot. Requests already in flight keep the scope they acquired.
- Renaming a group is a move: create the new group on the accounts, then clear
  the old one. In-flight requests finish on the scope they acquired.
- Only run one build in a cluster. A node on a build without this feature rewrites
  the scheduler snapshot without the shared keys, and nodes on the new build then
  schedule those accounts in independent mode until the snapshot is rebuilt.
  When rolling back to a build without the feature, clear shared mode first if the
  per-account limits must hold during the rollback.
- `shared_concurrency_*` keys are persisted in the scheduler snapshot allowlist.
