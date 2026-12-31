# Administration

Horizon-Prism has two admin surfaces: a web UI at `/admin` and the `admin` CLI. Both run the same admin commands with the same checks. Every change is recorded in the audit log with the operator who made it.

## Web admin UI

### Sign-in

- Operators sign in with their own atproto account, on their account's own server (OAuth). There are no local passwords.
- Only accounts on the operator list may sign in, and only from a server on the allowed-host list. An empty host list allows any server.
- The first operator is created with a one-time setup code (see [running](running.md)). After that, operators add other operators.
- A session ends after 30 days unused or a year in total, and at once if the operator is removed or their account moves to another server.
- `admin.web_ui = false` in `app.toml` removes `/admin` entirely. The CLI then does everything.

Behind a CDN, keep features that inject or rewrite scripts off for `/admin*`. The UI's security policy blocks them.

### Pages

The menu groups the pages by task. Appearance sits under your name at the top of the menu.

| Section | Page | What it shows or does |
|---|---|---|
| Overview | Home | Status at a glance, and a live feed of the records Horizon-Prism writes (never kryphocron content). |
| People | Members | List with readiness; add, remove, deny, allow, re-sync; auto-join and the member limit. |
| People | Operators | Operators and allowed sign-in hosts. |
| People | Look up | Look up an account and what Horizon-Prism holds for it, including its Refract state, its labels with their source (this Prism or a moderation service, with its list), and whether it is taken down here. |
| People | Invites | Member invites: on or off, how members earn them and how long codes last; codes outstanding and redeemed; each member's codes, allowance and invitees (as a list or an expandable chart), with how many of them were sanctioned; turn inviting off or on for a member or a whole branch, invalidate codes, give bonus invites, remove or deny; works in place. |
| Moderation | Labels · Cairn/Ozone | Labels the operator applied; add and remove. A card per moderation service, public and kryphocron services in their own groups: its label stream (connected, catching up, reconnecting or stuck, with the last connect error), at its head or behind for how long, the last position read, the newest label's age at the last read, its labels in force, those whose signature did not verify, and those dropped, misrouted ones named. A Takedowns card: what the services took down and Prism removed, what is being removed or fetched again, what waits on a PDS, what has been in work over an hour with its latest attempt failed in Prism, the oldest in work, and fetches given up in the last 24 hours with their errors, each with its part on kryphocron records. The moderation services (`moderation.services`, `moderation.kryphocron_services`), by DID, one per line, applied at restart; adding one asks you to type `moderation`. "Send labels to" (`moderation.label_service`): the service the operator's labels and takedowns are sent to, with the hourly check of Prism's role there. |
| Moderation | Blocks · Farsight | Blocked hosts and addresses, and what is blocked now. Then Farsight's status (when configured); the fallback and the memory of blocks. |
| Moderation | Bans · Refract | Banned servers, domains and address ranges; banned accounts, optionally with the addresses they used; accounts that may be a banned one returning. Then Refract (when used): Communities (with visitors' own likes), Accounts (each removable; removed ones stay removed unless added back) and Pending ends; works in place. |
| Moderation | Thread Lens | Who may use Thread Lens, and its request limit. |
| Modules | Reveal (Moderation) · Cairn | Cairn Mod Reveal: the moderators holding cairn's Reveal permission (read only, by handle), and its request limit. |
| Modules | Music · Horizon Amp | Who gets Horizon Amp (`music.access`) and the Amp list (add by handle, remove per row); the Music lists sync and Shared songs switches; remove one shared song, or turn one member's sharing off or on; the marks in force. |
| Modules | Verification | The Verification switch; the badges, edited in a designer with a live preview (an image badge's PNG is uploaded here); the trusted verifiers. |
| Modules | Communities · umbrae | The Umbrae communities switches (communities, everyone with Umbrae, private accounts and their takedowns); the managing-app ref and client ID to copy; the "Everyone-space labelers" list; each community kept here, added and edited, with its key, joining mode, default role, moderators, labeler and counts, and members added, changed or removed by hand. Counts only, never a member list. |
| Data | Indexing | What Horizon-Prism indexes, the switch between kryphocron only, community and the full network, a refill's progress, the full network's state and settings, and a full network trial. |
| Data | Storage | Database size against its budget, Redis, account ids, disks and compression; kryphocron posts' values (verified, waiting to be fetched from their PDS, given up, not matching their CID when received in the last 24 hours, and their size); the budget and how long records are kept. |
| Data | Jobs | Backfill and sync jobs; retry, scope check. |
| Data | Problems | Dead letters; replay or drop. |
| Kryphocron and Umbrae | Kryphocron posts · kryphocron | Reads, failed reads and stored counts; how deep threads go, how fresh reads must be, late notifications and how far back search reaches; timing floors under Advanced. |
| Kryphocron and Umbrae | Umbrae posts · umbrae | Whether Umbrae runs, labelers only or with Umbrae posts; setup steps and their state; the client ID; the labeler service and each labeler with its kind, state and counts, and the last pull; counts of Umbrae content by state; Open Umbrae and its counts; Umbrae bans, by handle; the `[umbrae]` settings, tuning under Advanced. Never an Umbrae post or a member list. |
| Apps | What apps see | Email confirmation, live now, trending topics, texts for features Horizon-Prism does not offer, bookmark counts and where public videos play from. |
| Apps | Extra services | Push notifications, age checks and contact import: passed on to their service or not offered. |
| Apps | Public page | The public page on or off and its name, with a link to it while it is on. |
| Network | Relays | Each relay's delay and host, the input rate, records waiting and processed, the stream state, and the relays kryphocron reads wait for (read-only). |
| Network | Account lookups · lodestar | Lodestar's state and counts; its address, with its rate and longest wait under Advanced. |
| Network | Profiles and caching | How long other networks' profiles are reused, and each network's background refresh. |
| Network | Request limits | Every request limit in one table: per second and at once. The Raised limits factor, and the Raised limits list (add by handle, remove per row; applied at once). |
| System | Health | Database, Redis, relays, disk and background checks, with one line per feature; while the full network is indexed, its crawl, labels, suspensions and writer. "Moderation labels" (public services) and "Kryphocron moderation labels" (kryphocron services) each fail while one of their services' streams is stuck, has been disconnected over 5 minutes, has been behind its head over 5 minutes, or sent a label whose signature did not verify, or for a subject its list does not take, in the last 24 hours, and while a takedown of their subjects has been in work for over an hour and either is not waiting on its PDS or failed in Prism on its latest attempt (one line each, a takedown counted once). "Kryphocron post values" fails while a post's value has waited over 24 hours to be fetched from its PDS without being given up. With Umbrae on: "Umbrae" (amber without `APP_UMBRAE_STATE_KEY_HEX`, or while content waits over an hour for a delegation), "Umbrae labelers" (amber while cairn's list or the pull fails, or the last pull is older than `umbrae.serve_stale_mins`), "Umbrae blobs" (amber when `blob_concurrency` × `blob_max_bytes` is over a quarter of the container's memory) and "Umbrae post readers". |
| System | Stats | How much is indexed, table sizes, requests per method. |
| System | About this server | Read-only facts about this server. |
| System | Audit log | Every change, who made it, how it ended, and sign-ins. Then the moderators' reads of Umbrae posts (`getHiddenPost`), newest first, by moderator and by author: when, who, the outcome, and the post by its local id only. |
| System | All settings | Searches every setting by words or technical name, each linking to its page, where it shows its current value, default, file value and when it applies; rarely changed ones sit under Advanced. Saved values that could not be used, changes waiting for a restart and app.toml changes; Restart under a supervisor. Also read-only pages for install-time values and the full running configuration (no secrets). |
| Your account | Appearance | Light, dark or the device's mode, a colour scheme and a font, for your account only. |

Old admin addresses redirect to their new pages.

With `APP_SUPERVISED=1` (set in the shipped compose file), the UI can restart `app` to apply settings that need a restart.

## CLI

Run it inside the container:

```sh
docker compose exec app /app/horizon-prism-rs admin <group> <command>
```

Commands that change state are queued and executed by the running `app`. The CLI waits for the result (up to `admin.command_timeout_secs`); if it times out, the command keeps running and `admin commands list` shows it. Read-only commands run directly.

| Group | Commands | Purpose |
|---|---|---|
| `member` | `add`, `remove`, `deny`, `allow`, `list` | Membership. `deny` keeps an account out and removes it if it is a member. `remove --not-sanction` counts against nobody who invited them. |
| `invites` | `status`, `tree`, `disable`, `enable`, `disable-branch`, `invalidate`, `grant` | Member invites, for a handle or DID. |
| `operator` | `add`, `remove`, `list`, `host add`, `host remove` | Who may sign in to the admin UI. `operator add` is the break-glass if you are locked out. |
| `settings` | `list`, `get`, `set`, `reset` | Saved settings, as in the UI. |
| `restart` | | Restart `app` under a supervisor. |
| `label` | `add`, `remove`, `list`, `service check` | Operator labels on accounts and records; check that the label service takes Prism's requests. |
| `indexing` | `public-scope`, `status`, `full-trial`, `full-check`, `full-complete` | Switch public indexing; show progress; try the full network for a while; check this machine against the relays; mark a full-network history complete by hand. |
| `scope` | `rebuild` | Run the scope check now. |
| `backfill`, `resync` | | Re-index accounts. `resync --private-and-members` is the recovery step after a relay gap. |
| `deadletter` | `list`, `replay`, `drop`, `sweep` | Records that failed to index. |
| `stream` | `info` | The stream's state, as on Relays. |
| `firehose` | `forget-cap` | Forget a relay's remembered reader capability, after its filter is gone. |
| `commands` | `list` | Queued admin commands and their state. |
| `lists` | `sync`, `purge` | Copies of lists used by members' list mutes and blocks. |
| `farsight` | `status`, `prime`, `forget` | Farsight (optional). |
| `refract` | `status`, `list`, `show`, `check`, `end`, `keep`, `unkeep` | Refract (optional). |
| `identity` | `compare` | Compare identity reads with and without Lodestar. Changes nothing. |
| `keygen` | | Print new signing and correlation keys. Reads no config. |
| `setup-code` | | Print the first-run setup code again. |

Outside `admin`, the binary also has `serve` (the default), `migrate status` and `healthcheck`.

`--help` on any command lists its options.
