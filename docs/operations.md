# Operations

## Metrics

`app` serves Prometheus metrics at `127.0.0.1:9091/metrics`. Scrape it from the host. [`docker/README.md`](../docker/README.md) has example alert rules and a line for every series.

Key metrics:

| Metric | Watch for |
|---|---|
| `firehose_consumer_lag_entries` | Stream entries not yet processed. Rising for minutes means the consumer is behind. |
| `firehose_worker_delay_seconds` | How far behind live each relay is. |
| `firehose_trim_gap_total` | The stream was trimmed before entries were read. Horizon-Prism re-syncs affected accounts. |
| `firehose_dead_letter_total` | Records that failed to index. |
| `private_read_degraded` | 1 while kryphocron reads are degraded. |
| `private_tier_last_event_age_seconds` | Time since the relays last delivered a kryphocron record. A day or more: check that the relays crawl your PDS. |
| `members_not_ready_total` | Members still in their first indexing. |
| `backfill_jobs{state}` | Backfill queue; `failed` should stay at 0. |
| `redis_memory_ratio` | Redis memory against `REDIS_MAXMEMORY`. |
| `db_budget_ratio` | Database size against `storage.budget_bytes`; not exported while no budget is set. |
| `record_recompress_remaining`, `profile_record_recompress_remaining`, `other_record_recompress_remaining`, `posts_dead_rows` | Post records, profile records and other kept records (lists, starter packs, gates, polls, labelers, settings) not yet compressed after an upgrade, and the dead rows the rewrite left in `posts`. |
| `xrpc_requests_total{nsid,class}`, `xrpc_request_seconds{nsid}` | Requests and latency per method. |
| `upstream_skipped_total{network,reason}` | Upstream calls skipped for rate, deadline or a tripped breaker. |
| `farsight_down`, `farsight_auth_failed_total` | Farsight outage or a bad key (if used). |
| `lodestar_fresh` | 1 while Lodestar is used (if configured). |
| `config_set_aside` | Settings Horizon-Prism started without, because they were wrong or missing. Above 0: see the Health page or the `config_set_aside` log lines. |
| `private_push_calls_total{outcome}` | Calls to the push service (if configured). `unauthorized` or `forbidden`: `[private_push] service_did` is wrong, or the push service does not list this AppView's DID. |
| `outline_writer_active`, `outline_through_age_seconds` | The thread outline's writer holds its lock, and how far behind the stream it is (if enabled). |
| `outline_missed_total{reason}`, `outline_holes_total{reason}` | Posts the thread outline could not record, and places it marked as missing a reply. |
| `outline_freshness{state}`, `outline_replays_total{why}` | Whether Thread Lens may use the outline now (1 for the current state), and how often it caught up from the stream, by cause. |
| `threadlens_outline_total{use}` | How each Thread Lens request that could use the outline was served: `tree`, or why not (`absent`, `incomplete`, `hole`, `too_big`, `stale`, `bridging_off`, `crosscheck`, `off`, `error`: the reads failed or took over 300 ms past the baseline). |
| `outline_crosscheck_total{result}` | The anchor's first Constellation page checked against the outline: `match`, `miss` (the request used Constellation instead), `pending`, `late`. |
| `public_feed_reader_lag_seconds` | How far the public page's live reader is behind the stream's own tail, or how long since it last finished a loop. Past 30 s it skips to the tail. |
| `public_feed_late_total` | Live-feed lines released after their half-second slot: Redis or the host is near saturation. Should stay at 0. |
| `public_feed_undecodable_total` | Stream entries the live reader could not read as an event; they give no line. |
| `public_indexing_breadth{breadth}` | 1 for the running breadth: `community`, `full`, or `narrowing` while full is being left. |
| `full_group_history{group,state}` | 1 for each record group's history state: `crawling`, `paused`, `complete`. |
| `full_crawl_repos_total{state,reason}`, `full_crawl_paused`, `full_crawl_car_bytes` | Crawled repositories by outcome; 1 while the crawl waits at the free-space floor; fetched repository sizes. |
| `full_crawl_identity_reads_total{source}` | The crawl's account lookups: `plc`, `did_web`, `plc_export`. |
| `firehose_dedupe_dropped_total{relay}`, `firehose_dedupe_relays`, `firehose_lane_queue_entries{lane}`, `firehose_lane_retries_total{lane,code}` | Copies of a commit already applied from another relay; relays sending whole copies; each writer lane's queue; conflicts retried in a lane. |
| `full_labels_lag_seconds{src}` | How far each subscribed labeler's stream is behind. |
| `account_suspended_total{relay}` | Suspended or taken-down accounts a takedown relay reported. |
| `identity_refresher_dropped_total` | Waiting handle checks dropped because the identity refresher's queue was over `identity.refresher_queue_max`. Account and deletion checks are never dropped. |
| `full_options_set_aside` | Full indexing options that could not hold as written and fell back; Health names each. |
| `umbrae_spaces{kind,state}`, `umbrae_syncs_total{kind,outcome}`, `umbrae_repo_failures_total{reason}` | Umbrae content held by state, syncs by outcome, and failed downloads (if Umbrae is on). |
| `umbrae_notify_total{kind,matched}`, `umbrae_delegations_total{outcome}`, `umbrae_labels{state}` | Notifications and confirmations from Umbrae hosts, delegations from members' clients, and Umbrae labels in effect. |
| `label_requests_total{event,outcome}`, `label_service_check{outcome}` | Labels and takedowns sent to `moderation.label_service`, and its latest role check (1 for the current outcome). |

## Full network

### Capacity

Full indexing of every record group grows the database by about 12 GB a day
from live ingest; likes are about half of it, posts a quarter. A crawl of the
whole network's history is about 10 TB. `[full] kinds` narrows it: posts and
profiles alone are about a quarter. Labels from Bluesky's moderation labeler
are about 770 bytes each; replaying its history (`label_backfill`) takes hours
at about 700 labels a second.

The writer must keep up with the relays: with full on, set
`firehose.writer_lanes` (4 to 8 on a mid-size machine) and run
`admin indexing full-check`, which measures this machine against the relays'
rate on a scratch database and advises a lane count. Health shows the writer
against the relays and the last check.

Nothing refuses full for lack of disk. The crawl pauses at
`[full] pause_free_percent` free; live ingest does not stop.

A relay's sidecar filter may leave out only collections full does not store.
Leaving out one it stores sets the relay aside for full. Members' commits
should pass every relay's filter too, or their repositories are re-read.

### Reclaiming disk

Deleting rows (leaving full, ending a trial, retention) does not return disk
to the system; Postgres keeps the space for reuse. To return it, run
`pg_repack` on the large tables, or `VACUUM FULL` (which locks each table
while it runs) in a quiet hour. Horizon-Prism never runs either.

### Backups

Back up the configuration, the database's members, private-tier and
`operator_settings` rows, or the whole database. Public data is rebuilt by
the crawl, so a full-network database need not be backed up whole.

### Redis's clock

Full indexing times each account's continuity by the stream's own entry ids,
which come from Redis's clock. A step forward of that clock makes every
waiting check fire at once: those accounts are re-crawled. Nothing is served
wrong; it costs crawl time. Keep the Redis host's clock synced.

### Trying full

`admin indexing full-trial start` (or "Try full network" on the Indexing
page, typed `FULL`) runs full indexing for a bounded time, records every row
it adds, then goes back to the mode it started from, removes what it added
and checks that nothing is left.

- It ends at the first of `[full_trial] hours` (default 24),
  `max_added_gb` of database growth (default 50) and
  `end_below_free_percent` of free space on the database volume (default
  10). `full-trial bounds` changes them while it runs; `full-trial end` (typed
  `END`) ends it now.
- Live only by default: no history crawl, and labelers from now on.
  `--history` (or `[full_trial] history`) crawls history too.
- Notifications and private-tier effects of rows only the trial stores are
  not sent.
- Its result, in words, is on `admin indexing status`, the Indexing page and
  Health. A failed check keeps the record; `full-trial check` runs it again,
  `full-trial dismiss` (typed `DISMISS`) drops it.
- `full-trial keep` (typed `FULL`) keeps full on for real.
- Not restored: accounts first seen during the trial stay as ids; facts about
  kept accounts stay; caches refill; disk is reclaimed only by the step
  above.

## The public page's live feed

`/` shows every event the relays deliver, about half a second after the relay sidecar wrote it. It has its own reader on the firehose stream (plain reads, no consumer group, its own Redis connection), so it never waits on ingest. Cost: a few percent of a Redis core at the highest measured input. A Redis clock more than a second off the host's is logged as `public_feed_clock_offset`.

**Bandwidth.** Every viewer gets every event; `[public_page] live_max_viewers` (default 50) is the only control. Past it, visitors get "busy". At about 43 bytes a line:

| Events a second | Per viewer | 25 viewers | 50 viewers (default) | 100 viewers | 200 viewers |
|---|---|---|---|---|---|
| 800 | ~0.4 Mbit/s | ~10 Mbit/s | ~20 Mbit/s | ~40 Mbit/s | ~80 Mbit/s |
| 4,500 | ~1.7 Mbit/s | ~42 Mbit/s | ~84 Mbit/s | ~170 Mbit/s | ~340 Mbit/s |
| 11,700 | ~4.2 Mbit/s | ~105 Mbit/s | ~210 Mbit/s | ~420 Mbit/s | ~830 Mbit/s |
| 15,300 (a relay replay) | ~5.4 Mbit/s | ~135 Mbit/s | ~270 Mbit/s | ~540 Mbit/s | ~1,080 Mbit/s |

On a metered or small link, lower the cap or set `live_feed = false`. A viewer that cannot keep up is ended with a count of what it missed. Hidden tabs close their stream.

**Proxy.** `/live` is a server-sent event stream: proxy it uncompressed and flushed at once, like `/admin/live`. The shipped Caddyfile's matcher is `@live path /admin/live /live`.

**Client addresses behind a CDN.** Per-address limits (2 live streams, `anon_read`) use the last `X-Forwarded-For` element from `[http] trusted_proxy`. Behind a CDN that is the edge, unless Caddy overwrites it. In Caddy's global options, and in **every** `reverse_proxy` block:

```
{
	servers {
		trusted_proxies static <the CDN's address ranges>
		client_ip_headers CF-Connecting-IP
	}
}

reverse_proxy app:3030 {
	header_up X-Forwarded-For {client_ip}
}
```

Use the header your CDN sets (`CF-Connecting-IP` is Cloudflare's). Without this, everyone behind one edge shares one address's limits.

## Umbrae

With `[umbrae] enabled` (see [configuration](configuration.md#umbrae)):

- **State key.** Umbrae posts need `APP_UMBRAE_STATE_KEY_HEX` (`openssl rand -hex 32`). Set the same key on every replica and back it up with `.env`; the Umbrae credentials and notify tokens in the database are sealed under it. With another key they do not open, and that content is not synced until it is delegated again. Without a key, Umbrae labelers still run and the log has `umbrae_no_state_key`.
- **Client key.** `APP_UMBRAE_CLIENT_KEY_HEX` signs Prism's client attestations. `APP_UMBRAE_CLIENT_KEY_PREVIOUS_HEX` and `APP_UMBRAE_CLIENT_KEY_NEXT_HEX` are published in the client metadata beside it; only the current key signs. A key's `kid` is its thumbprint, so it changes with the key.
- **Public endpoints.** Umbrae hosts call `/xrpc/com.atproto.space.confirmRegistration` and `/xrpc/com.atproto.space.notifySpaceUpdate` with no auth; PDSes call `/xrpc/com.atproto.managedspace.checkAccess` with the owner's service token; both read `/.well-known/did.json` and `/umbrae/client-metadata.json`. Keep them reachable: behind a CDN, do not challenge or block them. They are exempt from the global per-IP limit (a host sends everything from one address); past 200 notifications a second the rest are answered without a lookup.
- **Clients** call `app.nearhorizon.umbrae.*` directly with the `Atproto-Umbrae-Direct` header; a proxy must pass it.
- **Backups.** The Umbrae tables are private-tier tables: back them up with the members and private-tier rows, and the state key with them.

## Logs

Every service logs JSON to stdout.

```sh
docker compose logs -f app
docker compose logs --no-log-prefix app | jq -c 'select(.level == "ERROR")'
docker compose logs --no-log-prefix app | jq -c 'select(.target == "audit")'
```

`APP_LOG_LEVEL` sets the filter. Audit events come from kryphocron. The relay sidecars log a metrics line every 10 seconds.

## Degraded mode

Kryphocron reads depend on the private relays being current. When the slowest falls behind (two minutes by default), Horizon-Prism is **degraded**:

- A read is still served if every commit it depends on is held. Otherwise that post is missing from the answer.
- Responses carry `degraded: true` and a `retryAfter` hint.
- `private_read_degraded` is 1. The log has `private_read_degraded_started` (naming the relays behind) and `private_read_degraded_ended`.

Public reads are not affected. Degraded mode ends by itself when the relays catch up. See [degraded mode](design/degraded-mode.md).

Related client-visible states:

| Answer | Meaning |
|---|---|
| `400 NotReady` | The member's first indexing has not finished. |
| `503 Reindexing` | The member was ready, but indexing was interrupted (a gap, a divergence) and is being repaired. |

## Common issues

**`app` exits with code 78.** A migration is pending and the gate is closed, or a setting that stops a start is missing or malformed ([configuration](configuration.md#bad-settings)). The log says which. See [running](running.md).

**A sidecar restarts in a loop.** Usually a stale cursor: the relay no longer has the position the sidecar saved. Run `admin resync --private-and-members` first, then delete that sidecar's cursor key in Redis so it starts from live. The runbook has the exact steps.

**Redis is full.** Redis runs `noeviction`, so at the ceiling it refuses new entries and ingest stops. Raise `REDIS_MAXMEMORY` and recreate `redis`, or trim the stream and accept a gap. Horizon-Prism detects the gap and re-syncs members.

**Kryphocron posts never appear.** Check `private_tier_last_event_age_seconds`. The community PDS must have federation on and be crawled by every relay in `firehose.private_relays`. Also check that the author is a ready member.

**A member stays `NotReady`.** See the member's jobs on the admin UI's Members, Lookup or Jobs page. A record that fails to parse on every attempt keeps the member not ready (`authz_backfill_stuck_total`); the `authz_stuck` error log names it.

**Dead letters.** `admin deadletter list`, then `replay` to fetch the record again from its PDS, or `drop`. Replaying one for a member also re-syncs that member.

**Disk filling.** Horizon-Prism warns at 80% and 95% of `storage.budget_bytes`, which is not set by default: set it, or nothing warns before the disk fills. The admin Health page turns amber under 10% free. Space freed by deletions is reused by Postgres, not returned to the filesystem.

**Space after the 0057 upgrade.** Once 10,000 posts are stored, their records are compressed in the background. The old row versions are dead space that Postgres reuses but does not return to the disk. To return it, run `VACUUM FULL posts` in a quiet hour (it locks the table), or `pg_repack -t posts` without the lock.

**Slow search after an upgrade.** Search indexes build in the background after some upgrades. `_health` detail shows `search_indexes_ready`.

**Signed-in calls fail with 401.** The caller's token must have `aud` set to `did:web:<your host>` and `lxm` set to the method. Check that `/.well-known/did.json` is reachable and shows your hostname.
