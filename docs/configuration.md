# Configuration

## How it works

Horizon-Prism reads settings from three places:

| Source | Holds | Changes apply |
|---|---|---|
| `docker/.env` → `APP_*` environment | Hostname, database and Redis URLs, keys, secrets, the migration gate | at restart |
| `docker/config/app.toml` | Every non-secret setting. Every key shown is the default. | at restart |
| Admin UI (Settings) | Values saved over `app.toml`, kept in the database | some at once, the rest at restart |

A value saved in the admin UI wins over the file, which Horizon-Prism never writes. A save is checked against the whole configuration first. Each setting's page says when it applies. `admin settings list|get|set|reset` does the same from the CLI.

### Bad settings

Horizon-Prism starts whenever it can index. A setting that is unknown, of the wrong type or out of range is set aside: its default applies, or its feature is off. Each one is logged (`config_set_aside`), counted (`config_set_aside` gauge), and listed on the admin UI's Health page and in a banner on every page.

Only these stop a start (exit 78):

- `APP_PUBLIC_HOSTNAME`, the database and Redis URLs, and `APP_SERVICE_SIGNING_KEY_HEX`, missing or malformed;
- `app.toml` that is not TOML or cannot be read;
- `http.bind`, `http.trusted_proxy`, `firehose.stream_key`, `firehose.group`, `firehose.consumer_name`, `indexing.public_scope` and `scope.policy`, when wrong.

## Environment

| Variable | Purpose |
|---|---|
| `APP_PUBLIC_HOSTNAME` | Public DNS name. The AppView's DID is `did:web:<hostname>`. |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Database. The password must be hex. |
| `REDIS_MAXMEMORY` | Redis memory ceiling (default `6gb`). |
| `APP_SERVICE_SIGNING_KEY_HEX` | The AppView's signing key, from `admin keygen`. |
| `APP_CORRELATION_KEY_HEX` | Audit correlation key, from `admin keygen`. Without it a key is made at each start. |
| `APP_PRIVATE_CURSOR_KEY_HEX` | Cursor key for kryphocron feeds. Same on every replica. Without it a key is made at each start, and cursors stop working at a restart. |
| `APP_THREADLENS_CURSOR_KEY_HEX` | Optional. Cursor key for Thread Lens, from `admin keygen`. Same on every replica. Without it a key is made at each start, and Thread Lens cursors stop working at a restart. |
| `APP_SYSTEM_ACCOUNTS_KEY_HEX` | Optional. Switches system accounts on and seals their lists. 64 hex (`admin keygen` or `openssl rand -hex 32`). Same on every replica; keep it once lists exist (below). |
| `APP_UMBRAE_STATE_KEY_HEX` | Optional. Seals Umbrae's stored credentials and notify tokens. 64 hex (`openssl rand -hex 32`). Without it, `[umbrae]` runs Umbrae labelers only (below). Same on every replica; keep it ([operations](operations.md#umbrae)). |
| `APP_UMBRAE_CLIENT_KEY_HEX` | Optional. 64 hex: the P-256 key Prism signs its Umbrae client attestations with; its metadata is at `/umbrae/client-metadata.json`. `APP_UMBRAE_CLIENT_KEY_PREVIOUS_HEX` and `APP_UMBRAE_CLIENT_KEY_NEXT_HEX` are published beside it; the next key signs nothing. |
| `APP_ALLOW_STARTUP_MIGRATE` | `1` only while applying migrations. |
| `FARSIGHT_TOKEN` | Farsight API key, only if Farsight is used. |
| `CADDY_ACME_EMAIL` | Certificate contact. |
| `APP_LOG_LEVEL` | Log filter, e.g. `info`. |

## Main sections of `app.toml`

| Section | What it sets |
|---|---|
| `[http]`, `[metrics]` | Listen addresses; the one proxy address trusted for client IPs. |
| `[net]` | DNS resolvers for public and background lookups. |
| `[indexing]` | What is indexed: `kryphocron_only`, `community` or `full`. |
| `[full]`, `[full_crawl]`, `[full_trial]` | Full network indexing: its record groups, where blocks, counts and labels come from, suspended accounts, what full does when live ingest falls behind, the history crawl, and a trial's limits. See [indexing-and-scope.md](design/indexing-and-scope.md#full-network). |
| `[scope]` | Which accounts beyond members are indexed, and for how long. |
| `[community]` | Auto-enroll, member cap, readiness retry hints. |
| `[invites]` | Member invites (off by default). See below. |
| `[host_bans]` | Upkeep of server, domain and address bans. See below. |
| `[firehose]` | Stream names, batch size, dead letters, which relays are private relays; for full indexing, writer lanes and the commits they apply in one transaction, dedupe of relay copies, relays whose old reader runs a filter, and fallback URLs of relays. |
| `[identity]` | PLC directory, caches, optional Lodestar, the identity refresher's concurrency and queue bound. |
| `[private_read]`, `[private_notify]`, `[private_push]`, `[private_search]`, `[private_any_pds]` | [kryphocron](design/kryphocron.md) reads, notifications, push and search. |
| `[sync]`, `[backfill]`, `[index_request]` | Load on PDSes: head checks, backfill rate, catch-up. |
| `[db]` | Lock timeout; the most database connections Prism opens (`pool_size`, sized from the writers by default). |
| `[constellation]` | Upstream AppViews by PDS pattern, their rates, and the lookup order. |
| `[microcosm]`, `[counts]` | Constellation and Slingshot URLs; where public counts come from. |
| `[retention]`, `[storage]` | What is deleted and when; the storage budget (`budget_bytes`, the space the database may use; not set by default, and Health warns until it is). |
| `[cache]` | In-process cache sizes. |
| `[rate_limits]`, `[auth]` | Request limits per class; limits on token checks. |
| `[admin]` | Admin UI on/off, session lifetimes, live feed snippets. |
| `[public_page]` | The public page at `/` and its live relay feed. See below. |
| `[threadlens]` | Who may use Thread Lens and how much one response reads. |
| `[thread_outline]` | Who replied to whom, for Thread Lens. Off by default; see below. |
| `[farsight]` | Block-list index (optional), with its fallback and memory. |
| `[refract]` | Refract (optional, off by default). |
| `[moderation]` | The moderation services this Prism serves, and where its labels go. See below. |
| `[umbrae]` | Umbrae (optional, off by default). See below. |
| `[verification]` | Verification badges (off by default). See below. |
| `[music]` | Horizon Amp. See below. |
| `[plural]` | Pronouns and plural-system reads. |
| `[lists]` | Members' own list mutes and list blocks. |
| `[search]`, `[suggestions]`, `[trends]` | Search limits; suggestion and trend rules. |
| `[video]` | How public video embeds play. |
| `[lookup]` | The admin Look up page: labelers asked live, and its check of Bluesky's view. Set on that page. |
| `[thread]`, `[thread_v2]`, `[op_thread]`, `[known_followers]`, `[known_likers]` | How much one thread or "people you follow" answer reads. |
| `[bookmarks]`, `[drafts]`, `[thread_mutes]`, `[activity_subscriptions]`, `[notifications]` | Limits per member; whether bookmark counts show; how old a post may be and still be announced. |
| `[labels]`, `[labelers]`, `[starter_packs]`, `[unspecced]` | Limits on label queries, starter-pack counts, and what `getConfig` answers. |
| `[schema_backfill]`, `[schema_index]` | The background work after an upgrade. |
| `[services.*]` | Forward contact or age assurance to a server you run. |
| `[honest_501]`, `[features]` | Messages for methods not served; features this build lacks. |

The comments in `app.toml` describe every key it lists. `[umbrae]`, `[verification]`, `[music]`, `[invites]`, `[host_bans]` and `[lookup]` are not in it; all but `[lookup]` are described below.

## Setting up a new community

1. **Hostname.** Set `APP_PUBLIC_HOSTNAME=prism.example.org`. Clients address the AppView as `did:web:prism.example.org`; its DID document is at `/.well-known/did.json`.
2. **Community PDS.** In the `[[constellation.networks]]` entry named `community`, set `pds_patterns`:
   ```toml
   pds_patterns = ["pds.example.org", "*.pds.example.org"]
   ```
   A pattern is an exact host or `*.` plus a suffix. Accounts on these hosts are answered from local data.
3. **Relays.** `[firehose] private_relays` lists the relays that must crawl the community PDS; kryphocron reads wait for the slowest. Each label maps to a sidecar's relay URL in `[firehose.relay_labels]`; the sidecar configs are in `docker/firehose/`. See [firehose and relays](design/firehose-and-relays.md).
4. **Members.** Add them with `admin member add` or the admin UI. `[community] auto_enroll = true` (off by default) lets accounts on your PDS join by themselves; `enroll_pds_patterns` limits the hosts (empty means the community patterns), and `max_members` caps the total. See [membership](design/membership.md).
5. **Public indexing.** A fresh install starts with `public_scope = "kryphocron_only"`: only what kryphocron, Thread Lens and the Horizon features need, and clients use a public AppView for the rest. `community` also serves public timelines, search and the rest of `app.bsky.*`. See [indexing and scope](design/indexing-and-scope.md).
6. **Upstreams.** `[constellation.cascade] order` sets the order upstream AppViews are asked for accounts outside your community.

## Optional services

Horizon-Prism runs without any of these. Each is off until configured.

| Service | Setting | What it adds | Without it |
|---|---|---|---|
| Farsight | `[farsight] url` + `FARSIGHT_TOKEN` | Hides accounts that block a member through a block list. Lets Thread Lens show posts past blocks. | Those list blocks are not applied, and Thread Lens shows no posts past blocks. A member's own list blocks still work. |
| Farsight fallback and memory | `[farsight.fallback]`, `[farsight.memory]` | Keep list blocks applying while Farsight is down. | List blocks lapse during a Farsight outage. |
| Lodestar | `[identity] lodestar_url` | Faster identity and handle reads from a PLC mirror. | Identities come from `plc_url`, and handles are checked locally. |
| Constellation, Slingshot | `[microcosm]` | Counts, backlinks and records for content not stored here; reply lists in threads. | Set `[counts] public_source = "local"`. Threads and counts for outside content are less complete. |
| Refract | `[refract] enabled` and communities | See [Refract](design/refract.md). | Off by default. |
| Push service | `[private_push] url` + `service_did` | New kryphocron notifications wake members' devices. | Apps find them when opened. |

The Farsight fallback sends a member's DID and the accounts on their page to another AppView; read the warning in `app.toml` first. Farsight and Lodestar see which accounts you ask about, so use instances you run or trust. The push service sees which members have new kryphocron notifications and when, by DID alone; it must list this AppView's DID (`did:web:<APP_PUBLIC_HOSTNAME>`) as a sender.

## Music (Horizon Amp)

Who gets Horizon Amp, and two modules, on the admin page Modules > Music. Each applies at once.

`[music] access` says who gets Amp (`amp` in `getMembership`):

| Value | Who |
|---|---|
| `off` | Nobody. The Amp list is kept but not used. |
| `everyone` | Every caller; signed-out visitors through `app.nearhorizon.server.getPublicFeatures`. |
| `signed_in` | Every signed-in account. |
| `members` (default) | Members, ready or not, and the Amp list. |
| `list` | The Amp list only. |

The Amp list, on the Music page, adds its accounts at every value but `off`. Adding and removing are in the audit log (`music grant`, `music revoke`). Taking access away deletes nothing: a member's lists come back with it.

The modules are both off by default, and stay members-only whatever `access` says. A member without Amp gets `403 AmpNotAllowed` from their methods.

| Module | Setting | What it does |
|---|---|---|
| `music.sync` | `[music] sync` | Keeps a member's own music lists in step between their devices. Only the member reads or writes them. |
| `music.share` | `[music] share` | Lets other members play the songs a member ticked "plays for others", unless either one blocks the other. |

Horizon-Prism stores links only, never audio. Turning on `music.share` still makes you the host of those links. Before you turn it on, be ready to:

- answer reports about shared links;
- act on takedown requests, using the page's two actions: remove one shared song, or turn off one member's sharing. Both are in the audit log;
- in the US, register a DMCA designated agent with the Copyright Office.

A member's takedown hides their shared songs, and a member's removal deletes their lists.

## Member invites

`[invites]` lets members invite people with codes (see [membership](design/membership.md#invites)). Every key applies at once and is on the admin page People > Invites.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Members may make codes, and a code makes its user a member. Members earn from the first time this is on. |
| `first_after_days` | `14` | Days after a member is first ready until their first invite. |
| `every_days` | `7` | Then one every this many days. |
| `max_unused` | `5` | The most unspent invites a member holds. |
| `code_days` | `30` | Days an unused code lasts; then its invite comes back. |
| `max_per_hour` | `0` | Joins by invite in one hour, within `community.max_auto_enroll_per_hour`. 0: no limit of its own. |
| `auto_disable_after` | `0` | Turn a member's inviting off once this many of their invitees were sanctioned. 0: never. |

## Host bans

The bans themselves are made on the admin Bans and Blocks pages (see [blocks and moderation](design/blocks-and-moderation.md#host-bans)). `[host_bans]` sets their upkeep; it applies at restart.

| Key | Default | Meaning |
|---|---|---|
| `resolve_concurrency` | `16` | PDS hosts resolved at once for an address ban. |
| `address_refresh_hours` | `6` | Hours before a host's addresses are resolved again. |
| `ban_address_days` | `30` | Days an account ban's address blocks last. |
| `address_retention_days` | `30` | Days an address that called Horizon-Prism is kept after it was last seen. |
| `shared_address_dids` | `5` | An address used by more accounts than this is shared: never blocked by an account ban. |

## Thread outline

`[thread_outline]` keeps the reply structure of every public post the firehose delivers (author, record key, parent, root, time, rev, a deleted mark; no text). When it is fresh, holds the whole thread and Farsight is configured, Thread Lens's `getThread` reads parents and replies from it in one batch instead of walking Constellation level by level. Anything it cannot vouch for falls back to Constellation for that request.

It records every author network-wide, whatever `public_scope` says: about 3 million posts a day, about 17 GB at the default 30-day window. The daily retention run deletes older rows.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Record the outline. |
| `window_days` | `30` | Days a post's structure is kept (2 to 365). |
| `queue_messages` | `50000` | Messages queued for the outline writer. A full queue never slows ingest; the writer catches up from the stream. |
| `flush_ms` | `250` | How often the writer writes a batch. |
| `settle_secs` | `900` | Threads count as complete only for roots seen this long after coverage began. |
| `fresh_secs` | `30` | How far behind the stream the outline may be and still be used. |
| `max_tree` | `5000` | Rows read under an anchor. A larger subtree skips the outline, remembered for 10 minutes. |
| `max_thread` | `20000` | Rows of one thread scanned to check nothing is missing. A larger thread skips the outline. |
| `enforce_reserve` | `100` | Verdict lookups (of `threadlens.verdict_max_dids`) kept back for embedded posts. |

All keys apply at restart. Switching it off clears its progress; switching it on again starts coverage afresh. One process writes at a time (an advisory lock); a second waits and takes over. Watch `outline_writer_active`, `outline_through_age_seconds` and `outline_missed_total`.

## Public page

`[public_page]` sets the read-only page at `/` (see the [API guide](api.md#the-instance-page)). `enabled` and `name` can also be set on the admin Public page; the other keys are set here and apply at restart.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `true` | Serve the page. `false`: `/` is a 404. |
| `name` | `""` | The page's title; empty is `APP_PUBLIC_HOSTNAME`. |
| `about` | `""` | Plain text, a blank line starts a paragraph, at most 4,000 characters. |
| `contact` | `""` | One line; an `https:` or `mailto:` value is a link. |
| `source_url` | `""` | A link to the source (`https:`). |
| `live_feed` | `true` | The live relay feed at `/live`. `false` mounts no `/live` and `/` loads no script. |
| `live_max_viewers` | `50` | Live-feed viewers at once, at least 1. Each viewer costs about 0.4 Mbit/s at 800 events a second, about 5.4 during a relay replay ([operations](operations.md#the-public-pages-live-feed)). |
| `clients` | `[]` | Apps that use this instance, as `[[public_page.clients]]` with `name` and an `https:` `url`; at most 20. |

A link that is not `https:` is set aside. The page names no relay, only how many it receives from. The removed keys `self_check`, `policy_url` and `docs_url` are set aside like any unknown key.

## Moderation services

`[moderation] services` lists moderation services by DID. Each one may call the moderation methods (`tools.cairn.appview.*`, see the [API guide](api.md#moderation-services-toolscairnappview)), with a service token from its DID, bare or in the labeler form `<did>#atproto_labeler`. Empty, the default, refuses every caller.

```toml
[moderation]
services = ["did:plc:…"]
kryphocron_services = ["did:web:…"]
```

`kryphocron_services` lists the moderation services that label [kryphocron](https://github.com/skydeval/kryphocron) records. Horizon-Prism reads their labels with its service token and applies them to kryphocron records only (`tools.kryphocron.*`) and shows their other labels on a kryphocron post's view to its readers; a `services` entry's labels apply to accounts and every other record. A label for a subject its list does not take is dropped and counted. A `kryphocron_services` entry may call only `getRestoreStates` of the moderation methods.

`label_service` (empty by default; "Send labels to" on the Labels page) names one `services` entry. With it set, Prism applies none of the operator's labels itself: each add or removal is sent to that service as a moderation event, and applies when the label comes back on the service's stream. A service that answers that the subject is outside its scope leaves Prism to apply the label itself. The service must have Prism's DID on its team with `labels.apply`, `labels.system` and `takedowns`; Labels shows the hourly check of that, and `admin label service check` runs it now. The same service supplies cairn's verifier ([verification](#verification)) and, unless `umbrae.labeler_service` is set, the Umbrae labelers. A value that is not one of `services` is set aside.

In either list, an entry that is not a DID, is this Prism's own DID, or repeats an earlier one, is set aside alone. A DID in both lists keeps its `services` entry; its `kryphocron_services` entry is set aside. Moving a service between the lists ends the takedowns it made under the other, and its labels are read again from the start. Both apply at restart. They can also be set on the admin Labels page, where adding a service asks you to type `moderation`. Calls are limited by `[rate_limits] moderation` (20/s, burst 100, per service).

Horizon-Prism also reads each service's labels, from the `#atproto_labeler` endpoint (it must be `https`) and the `#atproto_label` key in the service's DID document, and enforces its takedowns, suspensions and hides in every indexing mode (see the [API guide](api.md#their-labels)). A service taken off its list stops applying at the next start; its stored labels are kept, so adding it back reads nothing again.

What a service takes down, Horizon-Prism removes, and fetches again from the PDS when the takedown ends. Two keys, in the file only, say how long that fetch keeps trying:

| Key | Default | Meaning |
|---|---|---|
| `restore_wait_hours` | `24` | While the PDS still takes the subject down. At least 1. Past it the fetch is given up and shown on Labels. |
| `restore_notfound_hours` | `1` | While the PDS answers a plain not-found. 1 to `restore_wait_hours`. Past it the record counts as deleted. |

## Umbrae

`[umbrae]` connects Prism to [Umbrae](https://github.com/skydeval/umbrae). Off by default; off, none of it is mounted or run. The admin pages are Kryphocron and Umbrae > Umbrae posts and Modules > Communities.

- **Umbrae labelers** run whenever `enabled` is on and a labeler service is set: `labeler_service`, else `moderation.label_service`. Their labels are shown to ready members only.
- **Umbrae posts** also need `APP_UMBRAE_STATE_KEY_HEX`. With it, Prism syncs what members delegate to it, serves it to the readers each author's settings admit, and lists `#umbrae_app` in its DID document. Without it, Health and the Umbrae posts page say so.
- **Moderator reads.** `app.nearhorizon.umbrae.getHiddenPost` is open to the holders of the read permission at the cairn Prism reads (`moderation.label_service`, else `labeler_service`), read every 5 minutes. With neither set, `hidden_post_readers` lists them. Until the first answer, nobody may read. Each call is in the audit log.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Run Umbrae. |
| `labeler_service` | `""` | The cairn whose Umbrae labelers Prism reads, by DID; empty uses `moderation.label_service`. Must be one of `moderation.services`, or it is set aside. |
| `hidden_post_readers` | `[]` | DIDs that may call `getHiddenPost` while no cairn is read. Handles are taken on the admin page. |
| `serve_stale_mins` | `60` | Minutes without a successful sync after which an author's Umbrae content is shown to the author only, and labelers' labels are not shown. |
| `stale_days` | `30` | Days without a successful sync after which it is dropped (0: never). Kept while the author's host holds the account (suspended, taken down, deactivated). |
| `blob_max_bytes` | `104857600` | The largest image or video Prism fetches. |
| `blob_concurrency` | `8` | Fetches at once. Health warns when this times `blob_max_bytes` is over a quarter of the container's memory. |
| `repo_max_bytes` | `16777216` | The largest copy Prism downloads in one sync. |
| `sync_concurrency` | `4` | Syncs at once. |
| `min_sync_gap_secs` | `2` | The least time between two syncs of the same thing. |
| `status_default_mins` | `240` | How long a status that sets no duration is shown. |

These apply at restart.

`[umbrae.communities]` makes Prism the managing app of the Umbrae communities kept on Modules > Communities. Both switches apply at once and need the state key.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Answer the PDS's access checks for these communities, take joins and the other `tools.umbrae.community.*` calls, and serve community posts and feeds. Off, the PDS refuses every member. |
| `everyone` | `false` | Answer the access checks for members' "everyone with Umbrae" content; the page's "Everyone-space labelers" may write labels into it. |
| `removal_retry_mins` | `5` | Minutes before a writer's missing community content is looked for again. Restart. |
| `full_sync_days` | `7` | Days between full re-syncs of each writer's community content. Restart. |

`[umbrae.private_accounts]` makes Prism a serving app for Umbrae private accounts. The switches apply at once.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Serve the private accounts registered here (`tools.umbrae.private.*`) to the people each owner's rules admit. Moderators are the only bypass. Off, the PDS refuses every reader. Needs the state key and `APP_UMBRAE_CLIENT_KEY_HEX`. |
| `takedowns` | `true` | An owner's own `!takedown` label on one of its records hides that record from everyone, the author included, until the label is deleted. |
| `followers_stale_hours` | `24` | Hours an owner's approved followers are still used while their list cannot be synced; past it, approved followers see nothing. Restart. |

`[umbrae.open_access]` and `[umbrae.bans]` are on the Umbrae posts page and apply at once.

| Key | Default | Meaning |
|---|---|---|
| `open_access.enabled` | `false` | Open Umbrae: any signed-in account whose PDS supports spaces may use this Prism as its Umbrae app, member or not. It gets no other member feature. Without Farsight, non-members' Umbrae posts stay hidden. |
| `open_access.retention_days` | `30` | Days after it is turned off until spaces only non-members kept are dropped (0: never). |
| `open_access.warn_records` | `5000000` | Health warns past this many Umbrae records held (0: never). |
| `bans.mod_retention_days` | `30` | Days a banned account's Umbrae posts are kept, for moderators only, before they are purged (0: at once). |

## Verification

`[verification]` gives verification badges. Off by default; the admin page is Modules > Verification. Every key applies at once.

| Key | Meaning |
|---|---|
| `enabled` | Profile views carry `badges` (and the stock `verification`, which counts the default badge only); `getBadges` and `getSubjectBadges` list them (empty while off); the trusted verifiers' records are indexed. Turning it on lists every trusted verifier's records again from its PDS (at most 50,000 each). Off, nothing is shown or indexed and rows are kept. |
| `badges` | `[[verification.badges]]`, in display order: `id`, `name` (1 to 64 characters), `description` (at most 300), `color` (`#RRGGBB`), `order` and a `design` (shape, fill, mark, outline, a dark-theme variant, or an uploaded PNG served at `/badges/<hash>.png`). The default badge, `id = "verified"`, is always there. |
| `trusted_verifiers` | `[[verification.trusted_verifiers]]`: `did`, `kind` (`own`: its badge records name this Prism's badge ids; `foreign`, the default: only through `map`), `stock_as` (the badge its `app.bsky.graph.verification` records give, `verified` by default) and `map` (its badge ids to this Prism's). |

With `moderation.label_service` set, cairn's trusted verifier is trusted too, as `own`, and wins over a line for the same DID.

## Rate limits

Each request class is a token bucket: `per_sec` and `burst`. Anonymous callers are keyed by IP, signed-in callers by account, and a global per-IP bucket backs both. Classes: `anon_read`, `auth_read`, `search_anon`, `search_auth`, `write`, `private`, `thread_lens`, `index_request`, `resolve`, `refract`, `plural_anon`, `plural_auth`, `system_accounts`, `moderation`, `aster` (2/s, burst 10), plus the service-proxy classes. `[rate_limits.endpoint_class]` moves one method to another class.

Accounts on the Raised limits list (the admin Request limits page) get `raised_factor` (default 10, 1 to 1000) times the rate and burst of every class keyed by account, except `moderation`. Classes keyed by IP, and the global per-IP bucket, stay the same. The list and the factor apply at once; each add and removal is in the audit log.

`[farsight] blocks_check_rate_per_sec` (500) and `blocks_check_burst` (1000) bound the calls `app.nearhorizon.blocks.check` and kryphocron's block checks make to Farsight, apart from `rate_per_sec`.

## System-accounts key

`APP_SYSTEM_ACCOUNTS_KEY_HEX` is separate from the other keys so lists survive their rotation. Without it the feature is off and nothing is stored. With it, `getMembership` lists `account.systemAccounts` for every signed-in account.

Once a list is stored, keep the key and back it up. If a start finds lists but no key, or another key, Horizon-Prism starts with only system accounts **locked**:

- the five methods answer 501 ("System accounts are unavailable on this AppView for now; lists are kept"), and `getMembership` leaves `account.systemAccounts` out;
- no entry is read, added or removed (a deleted account's own list is still deleted);
- every identity, account, handle and tombstone event is recorded in `sysacct_pending` (up to a few hundred thousand short rows a day on the full network);
- the log (`system_accounts_locked`) and the Health page ("System accounts", red) say which case it is.

Set the right key and restart. Accounts deleted meanwhile leave every list, the recorded accounts are re-checked by the identity refresher, and the methods serve again once that is done: usually minutes, up to a few hours (Health is amber meanwhile; the start is never held). Every replica needs the same key: one started without it is locked and keeps recording, and a replica starting meanwhile waits to serve until none is locked. Catching up holds the recorded rows in memory, about 100 MB per week the key was missing; after a long lock, give the process room or empty `sysacct_pending` first (deletions seen meanwhile then reach lists only through later events).

A key that is not 64 hex characters is set aside, and system accounts are off. There is no rotation. To start over, stop `app` and run:

```sql
TRUNCATE sysacct_entries, sysacct_lists, sysacct_used_tokens, sysacct_key, sysacct_pending;
```

Every list is then gone; the next start records the new key.
