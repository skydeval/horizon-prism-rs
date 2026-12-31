# API guide

Horizon-Prism speaks XRPC over HTTPS at `https://prism.example.org/xrpc/<method>`. It serves the stock `app.bsky.*` read API for its community, a few `com.atproto.*` methods, Horizon's `app.nearhorizon.*` extensions, the moderation methods (`tools.cairn.appview.*`) and, with [Umbrae](https://github.com/skydeval/umbrae) on, the `tools.umbrae.*` methods of a serving and managing app. Errors use the atproto shape `{"error", "message"}`.

Lexicons for the `app.nearhorizon.*` methods and records, other than `app.nearhorizon.umbrae.*`, live in [`lexicons/app/nearhorizon/`](../lexicons/app/nearhorizon/). The `tools.umbrae.*` lexicons are Umbrae's own. The moderation methods' lexicons are a copy of their publisher's, in [`lexicons/tools/cairn/appview/`](../lexicons/tools/cairn/appview/). The stock lexicons are atproto's own.

Horizon-Prism never writes to a repository. Clients write records to their own PDS. Horizon-Prism reads them from the firehose (see [firehose-and-relays](design/firehose-and-relays.md)).

## The instance page

`GET /` is a read-only HTML page about the instance, the same for every visitor and with no sign-in: what it is and its version, the operator's own text, contact, apps and source link, and the relay events as they arrive with their rates. It never names a member and never shows how far Horizon-Prism's own processing has got. It is rebuilt every 15 s, may be cached for 30 s (`Cache-Control: public, max-age=30`), and is charged to `anon_read`. An operator turns it on or off with the admin UI's Public page (applied at once) or `[public_page] enabled`; when off, `/` is a 404. "Public page name" sets its title.

`GET /live?page=<32 hex>` is the page's live feed, server-sent events with no sign-in: every event the relays deliver except `tools.kryphocron.*` commits (which still count in the rates), released by entry time about half a second after arrival. Each line is the event's own fields: time, action, the first op's collection (or the event type, `#identity`, `#handle`, `#account`, `#tombstone`), and the DID. Events: `backlog` (the newest 20 lines, with `c`, `boot`, `since`, `kinds_since` and the last `skipped` span), `lines`, `counts` (`{e, t, arrivals, totals, events, received, input}`; totals are kept across restarts and count each event once, whichever relay sent it), `skipped` (`{from, to, why}`), `gap` and `end` (`renew`, `replaced`, `rotated`, `busy`, `slow`). `lines` are dictionary-coded: `{"e","c","t0","n":[nsids],"l":[[s, a, n, m, id], …]}`, where `s` is seconds after `t0`, `a` is `c`/`u`/`d`, `a`/`i` for an account's active flag, or empty, and `m` is `p` (`did:plc:`), `w` (`did:web:`) or empty (the whole string in `id`). `c` counts published lines, so a reconnecting client can tell what it missed. A browser must send same-origin Fetch Metadata; a client without `Sec-Fetch-Site` or `Origin`, such as `curl`, may read it too, within the viewer caps (2 per address).

`/favicon.svg` (and `/favicon.ico`, the same SVG) is the instance's icon.

## Stock methods (`app.bsky.*`)

| Area | What Horizon-Prism serves |
|---|---|
| actor | `getProfile`, `getProfiles`, `searchActors`, `searchActorsTypeahead`, `getSuggestions` |
| feed | `getPosts`, `getPostThread`, `getAuthorFeed`, `getTimeline`, `getListFeed`, `getActorLikes`, `getLikes`, `getRepostedBy`, `getQuotes`, `searchPosts` |
| graph | follows, followers, lists, starter packs, relationships, known followers, suggested follows; mutes and mute lists (read and write); blocks and list blocks (read) |
| notification | `listNotifications`, `getUnreadCount`, `updateSeen`, preferences, activity subscriptions |
| bookmark, draft | create, delete and list bookmarks; create, update, delete and list drafts |
| labeler | `getServices` |
| unspecced | thread v2, suggestions, trends and trending topics, `getConfig`, starter-pack suggestions |

Signed-in stock methods (timeline, notifications, mutes, bookmarks, drafts and the like) serve members only. See [membership](design/membership.md).

**Public indexing off.** An operator can run Horizon-Prism without a public index. Then the public stock reads (profiles, posts, feeds, search, graph, notifications, bookmarks, suggestions, labeler services, `getRecord`) answer `501 NotImplemented` and tell the client to use its public AppView. Mutes, blocks, drafts, labels, handle resolution and every `app.nearhorizon.*` method keep working. While public indexing is being turned on, the same methods answer 501 with a "being turned on" message. See [indexing-and-scope](design/indexing-and-scope.md).

### Not served (`501 NotImplemented`)

These stock methods answer `501 NotImplemented` from a real route, so a client can tell "not here" from "broken":

| Family | Methods | Can be forwarded? |
|---|---|---|
| Feed generators | `getFeed`, `getFeedGenerator(s)`, `getActorFeeds`, `getSuggestedFeeds`, `describeFeedGenerator`, `sendInteractions`, popular/suggested feeds | No |
| Preferences | `actor.getPreferences`, `actor.putPreferences` (these belong to the PDS) | No |
| Reports | `com.atproto.moderation.createReport` | No |
| Video | `app.bsky.video.*` | No |
| External embeds | `embed.getEmbedExternalView` | No |
| Push | `notification.registerPush`, `unregisterPush` | No |
| Age assurance | `app.bsky.ageassurance.*`, unspecced age-assurance methods | Yes, `[services.age_assurance]` |
| Contact import | `app.bsky.contact.*` | Yes, `[services.contact]` (except `sendNotification`) |

An operator can forward the forwardable families to another server with `state = "proxy"` and a `proxy_url`. An operator can also declare custom services for its own NSIDs. See [configuration](configuration.md).

Any other well-formed NSID Horizon-Prism does not know answers `501 MethodNotImplemented`.

## `com.atproto.*`

| Method | Notes |
|---|---|
| `com.atproto.identity.resolveHandle` | Public |
| `com.atproto.label.queryLabels` | Public |
| `com.atproto.repo.getRecord` | Public; needs public indexing on |
| `com.atproto.space.confirmRegistration`, `com.atproto.space.notifySpaceUpdate` | Umbrae hosts, no auth (POST); see [Umbrae](#umbrae) |
| `com.atproto.managedspace.checkAccess` | The PDS, with the owner's service token; see [Umbrae](#umbrae) |

## Horizon extensions (`app.nearhorizon.*`)

| Family | Methods | Who may call |
|---|---|---|
| `actor` | `getMembership` | Signed in |
| `private` | `getPosts`, `getPostVersions`, `getPostThread`, `getAuthorFeed`, `getTimeline`, `getReplies`, `searchPosts`, `getLikes`, `getRepostedBy`, `getQuotes`, `createBookmark`, `deleteBookmark`, `getBookmarks`, `listNotifications`, `getUnreadCount`, `updateSeen`, `getNotificationPreferences`, `putNotificationPreferences`, `putActivitySubscription`, `listActivitySubscriptions` | Ready member |
| `private` (appearance) | `getAppearance`, `putAppearance`, `releaseAppearance` | Member (ready or not); a removed member may read and release its own retained appearance |
| `private` (audiences) | `createAudience`, `updateAudience` (POST) | Ready member, its own audiences |
| `private` (audiences) | `deleteAudience` (POST), `listAudiences` | Member (ready or not), its own audiences |
| `threadLens` | `getThread`, `resolve` (both POST) | Any signed-in account (the default), or ready members only if the operator sets `threadlens.access = "members"` |
| `refract` | `fill`, `getPostThread`, `getAuthorFeed`, `getAuthorReposts`, `getReplies`, `getTimeline`, `listNotifications`, `getUnreadCount`, `searchActors`, `searchActorsTypeahead`, `searchPosts`, `getEngagement`, `getCommunities` | Signed in; non-members are served as visitors |
| `plural` | `getRecords`, `listMembers` | Public |
| `account` | `getSystemAccounts`, `addSystemAccount`, `removeSystemAccount`, `getSystemAccountStatus`, `leaveSystemAccounts` | Signed in, member or not; each answers for the caller only |
| `index` | `requestRecord` (POST) | Signed in, for the caller's own records |
| `poll` | `getPolls` | Public; polls inside kryphocron and Umbrae posts, only to a signed-in reader of the post |
| `poll` | `listNotifications`, `getUnreadCount`, `updateSeen` (POST) | Signed in |
| `edits` | `getEdits` | Public |
| `invite` | `getStatus`, `listCodes`, `createCode` (POST) | Member (ready or not) |
| `invite` | `redeem` (POST) | Signed in, not a member |
| `aster` | `getPostThread`, `getProfile`, `getAuthorFeed`, `getPrivateAuthorFeed`, `getFollowers`, `getFollows` (all POST) | Moderators holding cairn's Reveal permission; `getPrivateAuthorFeed` also needs a ready member |
| `constellation` | `resolveDid` | Public |
| `blocks` | `check` (POST) | Ready member |
| `settings` | `get`, `put` (POST) | Member (ready or not), its own settings |
| `verification` | `getBadges`, `getSubjectBadges` | Public |
| `server` | `getPublicFeatures` | Public |
| `music` | `getLists`, `putLists` (POST), `getSharedSongs` | Member (ready or not) who gets Amp |
| `umbrae` | See [Umbrae](#umbrae) | Direct calls; see there |

- **private**: [kryphocron](https://github.com/skydeval/kryphocron) posts. See [kryphocron](design/kryphocron.md).
- **threadLens**: whole-thread views that bridge across AppViews and blocks. See [thread-lens](design/thread-lens.md). A post node with `embedWhole: true` has a quote card the caller's own AppView would show (apply mutes client-side); without it, re-read the post. Needs Farsight.
- **refract**: optional; off, every method answers `400 NotEnabled`. Skip `fill` for an author whose PDS host matches none of `getCommunities`' patterns. See [refract](design/refract.md).
- **plural**: pronouns and plural-system records. Optional; with `plural.enabled` off both methods answer 501. See [pronouns-and-plural](design/pronouns-and-plural.md).
- **account**: system accounts, a list of the other accounts of the caller's plural system, readable only by the caller. Adding one takes a proof from that account's server (`lxm` `app.nearhorizon.account.confirmSystemAccount`). Writes and proofs need fresh tokens (at most 65 s, used once). Off, or while the operator's key is unavailable, methods answer 501. See [system-accounts](design/system-accounts.md).
- **index.requestRecord**: index a record the caller just wrote, fetched from the caller's PDS. Answers `status` (`indexed`, `deleted`, `out_of_scope`, `unchanged`) and `caughtUp`.
- **poll**: `getPolls?uris=…`, 1 to 25 polls with their totals, as far as each poll shows them to the caller; never who voted. The notifications are about public polls: votes, and polls ending soon or ended.
- **edits.getEdits**: `?uris=…`, 1 to 25 public posts. For each one a member edited more than 5 minutes and at most 30 days after Horizon-Prism first saw it, the latest version and the earlier late ones. Other posts are left out.
- **invite**: member invites. `createCode` turns one of the caller's invites into a code; `redeem` makes the caller a member and answers as `getMembership` does. `getStatus` and `listCodes` answer while invites are off; the other two then answer `InvitesDisabled`. See [membership](design/membership.md#invites).
- **aster**: Cairn Mod Reveal. Threads, profiles, feeds and follows as a signed-out reader sees them, with blocks between any accounts set aside. `getPrivateAuthorFeed` reads kryphocron posts as the caller may, blocks aside. Takedowns still apply. Anyone else gets `NotPermitted`. Needs a cairn label service (`moderation.label_service`).
- **constellation.resolveDid**: a routing hint for a DID: its PDS, handle, home network and home AppView.
- **blocks.check**: `{others: [did]}`, 1 to 100. The block state between the caller and each, both ways, with every list, as Farsight reports it: one result per distinct DID, in order, with `blocking` (`direct`, the caller's block record URI; `lists`), `blockedBy` (`direct`, a boolean; `lists`) and `partial`. `partial: true` means Farsight gave no answer for the pair (not configured, busy, timed out) or called it incomplete: only what it did report, and the caller's own block record, is asserted; ask Bluesky's AppView instead. A list whose record cannot be read has an empty name and cid and the moderation-list purpose. Answers are kept per caller for 60 s. Served in every indexing mode.
- **settings**: a member's Horizon client settings, synced between its clients. A map of names (1 to 64 letters, digits, `.`, `_`, `-`) to `{value, updatedAt}`; values are any JSON, kept whole. `put` merges: per name, a later `updatedAt` wins, so an out-of-order push never rolls a setting back; `value: null` deletes. At most 256 names a put, 64 KiB a value, 256 KiB of values in all, `updatedAt` at most 5 minutes ahead; an invalid put writes nothing (`ValueTooLarge`, `SettingsTooLarge`). `Cache-Control: private, no-store`. Served in every indexing mode.
- **verification**: the badges this Prism gives, in order with the default (`verified`) first, and each badge's design; and the badges up to 100 accounts hold (`?dids=…`), for clients that read profiles from another AppView. Profile views carry the same in a `badges` array beside the stock `verification`, which counts the default badge only. Both empty while verification is off. See [configuration](configuration.md#verification).
- **server.getPublicFeatures**: what a signed-out visitor may use: `{features}`: `amp` while Amp is open to everyone, `umbrae.open` and `invites` while each is on. Always `200`, `[]` when there is nothing; `Cache-Control: public, max-age=60`. A missing answer means an older Prism.
- **music**: Horizon Amp. `getLists` and `putLists` keep a member's own music lists (the `settings` merge rules, keyed by list id, plus `$prefs`), with `music.sync` on. `getSharedSongs?actor=` gives the songs a member ticked "plays for others", with `music.share` on; none across a block, a takedown, or the operator turning that member's sharing off. A module that is off answers `501 MethodNotImplemented`; a caller without Amp, `403 AmpNotAllowed`. Prism stores links only.

## Umbrae

Served while the operator runs Umbrae (`[umbrae] enabled`, `umbrae.read` in `features`). The labeler methods need only that; everything else also needs the operator's state key, and is otherwise not served. Answers carry `Cache-Control: private, no-store`. While Umbrae runs, every response to a request with an `Authorization` header is `private, no-store` with `Vary: Authorization`.

### `app.nearhorizon.umbrae.*`

Deprecated where a `tools.umbrae.*` method does the same, and still served.

Called straight to Horizon-Prism, never through a PDS proxy, with a service token for the method and the header `Atproto-Umbrae-Direct: 1`. A call without the header gets the answer a non-member gets. Rate class `private`.

| Methods | Who may call | Anyone else |
|---|---|---|
| `getLabelers` (GET), `getLabels` (POST, at most 100 subjects), `getLabelerImage` (POST) | Ready member | Empty answer (`getLabelerImage`: not found) |
| `putDelegations`; `getSpaces` (GET); `getFeed`, `getPosts`, `getPostVersions`, `getPolls`, `getPostGates`, `getPostThread`, `getReplies`, `getReplyCounts`, `getAuthorFeed`, `getFollowingTimeline`, `getBookmarks`, `getBlob`; `getProfiles`, `getProfileImage`, `getMyProfileCopies`, `getFollows`; `listNotifications`, `getUnreadCount`, `updateSeen`; `getCommunities`, `getCommunityFeeds`, `getCommunityFeed`, `getFeedPosts`; `getLists`, `getList`, `getListSubscriptions`, `getListOptOuts`; `getVerifications`, `getFeedGenerators`, `getStarterPacks`, `getStarterPack` (POST unless marked) | Admitted (below) | `400 NotEnrolled` |
| `getHiddenPost` (POST) | A moderator holding the read permission (see [configuration](configuration.md#umbrae)) | `403 NotPermitted` |
| `listPrivateNotifications` (GET) | Any account, with a token as for `tools.umbrae.private.*` | |

- **putDelegations**: the member's client hands Horizon-Prism the delegations of its Umbrae content, at most 25 a call; the answer gives each entry's status, what Prism still `wanted`, and `callAgainBy`.
- **Cursors** are sealed for the caller and method; one that does not open is `400 InvalidCursor`: load from the top.
- **getHiddenPost** reads any Umbrae post Prism holds, for moderation, whatever the author's audience. Every call is logged before the answer; the audit log shows it by local ids only. A post withheld by moderation is not shown.

### `tools.umbrae.*`

Called through the caller's PDS (`atproto-proxy: did:web:prism.example.org#umbrae_app`) or directly, with a service token: `aud` Horizon-Prism's DID, bare or `#umbrae_app`; `lxm` the method. Rate class `private`. "Admitted" means a member, ready or not, or any signed-in account while Open Umbrae is on (`umbrae.open_access.enabled`); others get `403 NotAdmitted`. An account banned from Umbrae gets `403 Banned`.

| Family | Methods | Who may call | When off |
|---|---|---|---|
| `community` | `getCommunity`, `listMembers`, `listMyCommunities`, `getTimeline`, `getFeedPosts`, `getPostThread`, `listInteractions`, `listRecords`, `getRecords`, `getBlob` (GET); `join`, `leave`, `decide`, `invite`, `cancelInvitation`, `remove`, `registerSpace`, `registerProfile`, `registerBlocks` (POST) | Admitted; `getCommunity` also the community's labeler account | `umbrae.communities.enabled` off: `503 Unavailable` |
| `space` | `listSpaces`, `getTimeline`, `getPostThread`, `listInteractions`, `listRecords`, `getRecords`, `getBlob` (GET); `putDelegations` (POST) | Admitted | |
| `private` | `register` (members only), `unregister`, `requestFollow`, `withdrawRequest`, `unfollow` (POST); `listRequests`, `getAccess`, `getAdmitting`, `getTimeline`, `getPostThread`, `listRecords`, `getRecords`, `listInteractions`, `getBlob`, `listNotifications`, `getUnreadCount` (GET); `updateSeen` (POST) | Any account | `umbrae.private_accounts.enabled` off: `503 Unavailable` |
| `actor` | `getProfile`, `getProfiles`, `getProfileBlob`, `getRelationships` (GET) | Admitted | |
| `notification` | `listNotifications`, `getUnreadCount` (GET); `updateSeen`, `putPreferences` (POST) | Admitted | |
| `feed` | `getFeedSkeleton` (GET) | Admitted | |

A refusal names its reason (`CommunityNotFound`, `NotAllowed` (403), `JoinClosed`, `Removed`, `AccountNotFound`, `BlockedByActor`, `BlockedActor`, `RecordNotFound` and others).

### Umbrae hosts and the PDS

- `POST com.atproto.space.confirmRegistration` and `notifySpaceUpdate`: no auth. A notification only prompts a sync; every one answers `200 {}` after the same work, so the answer tells nothing. A confirmation echoes its challenge only when it matches, else `400 InvalidRequest`. Bodies over 16 KiB are not read. No per-IP limit; past 200 notifications a second the rest are answered without a lookup.
- `GET com.atproto.managedspace.checkAccess?space&repo&clientId`: `{read, write}`, for the PDS, with a token from the owner (`aud` bare or `#umbrae_app`). `503` while the matching switch is off, so the PDS fails closed.
- The DID document lists `#umbrae_app` (type `UmbraeManagingApp`) while Umbrae posts are served. `/umbrae/client-metadata.json` is the client's metadata (`404` without a client key).

## Moderation services (`tools.cairn.appview.*`)

Service-to-service methods for the moderation services the operator names in `[moderation] services`. A `kryphocron_services` entry may call `getRestoreStates` only. Every other caller is refused.

| Method | What it answers |
|---|---|
| `getMemberships` (GET) | `?dids=…&dids=…`, at most 100. `publicScope` (`community` while public indexing is on or turning on; `kryphocron_only` while off, turning off, or held) and, per distinct DID in first-asked order, `status`: `member` (ready), `indexing`, `reindexing` or `notMember`. With no `dids`, the scope alone. It never enrolls a DID or fetches anything. `Cache-Control: private, no-store`. |
| `getRestoreStates` (GET) | `?subjects=…`, at most 100: DIDs or record at-URIs as the caller labelled them. Per distinct subject, in first-asked order, `state` (`removing`, `active`, `restoring`, `restored`, `abandoned` or `none`), `lastAnswer`, and its times. Callable by `moderation.services` and `moderation.kryphocron_services` DIDs. A caller sees only subjects its own `!takedown` labels took down, of the kind its list takes; any other subject, and one not yet taken down, is `none`. Reads only Horizon-Prism's takedown state. `Cache-Control: private, no-store`. |
| `getRecordVersions` (GET, or POST with a JSON body) | `?uri=…&cid=…` (`cid` optional). The version Horizon-Prism holds now of a kryphocron post or of a public record whose table keeps the record (posts, profiles, lists, starter packs, threadgates, postgates, polls, labeler services, self records): `versions` (at most one, its `value` in ATProto JSON, served only when it re-encodes to its CID; empty for another `cid`, or while its value is not yet verified), `live` (`cid`, `at`: when that CID last became current; `tracking` for public records), and `degraded`. No older versions and nothing deleted: a record not held now (never indexed, deleted, purged, taken down, likes, reposts, follows, blocks, other kryphocron records) is `400 RecordNotFound`. Served whatever its hiding state and its author's membership. `Cache-Control: private, no-store`. |
| `getUmbraeBlob` (POST) | `{uri, cid}`: a blob referenced by an Umbrae post or profile Horizon-Prism holds, fetched from its host, with its declared type; the service checks the CID. Not a repost. `400 RecordNotFound` when no held record references it, `413 BlobTooLarge` over `umbrae.blob_max_bytes`, `503 Unavailable`. Needs Umbrae posts served. |
| `checkCommunityMembership` (POST) | `{labeler, did}` → `{member}`: whether `did` is a member, in any role, of a community kept here whose labeler is `labeler` (its Umbrae id). False while communities are off, for an unknown labeler or a malformed DID. Needs Umbrae posts served. |
| `listKryphocronPosts` (GET) | Exactly one of `?author=…`, `?replyParent=…` or `?quoteOf=…` (the clear quote, else the embedded record), with `limit` (1 to 25, default 25) and `cursor`. The kryphocron posts held now, newest `createdAt` first, each with `uri`, `cid`, `createdAt`, its clear fields as `value` (no `text`, `facets`, `embed` or `encodedContent`) and `verified` (false while its value is not yet verified: `value` is then built from the indexed fields), and `degraded`. Served whatever their hiding state and their authors' membership. `Cache-Control: private, no-store`. |

`degraded` is true while the relays are behind: for a kryphocron post and the listing, any relay in `firehose.private_relays`; for a public record, every relay.

Auth is a service JWT:

- `iss`: a DID in `moderation.services` (or, for `getRestoreStates`, in `moderation.kryphocron_services`), bare (signed with its `#atproto` key) or `<did>#atproto_labeler` (signed with its `#atproto_label` key). The labeler form is accepted on these methods only.
- `aud`: Horizon-Prism's DID, bare or `#bsky_appview`.
- `lxm`: the method's NSID; `exp − iat` at most an hour.

No token is `401 AuthRequired`. A DID not configured is `401 InvalidToken`, before anything is resolved or read. Parameters are read only after auth, so a malformed request from anyone else is `401`, not `400`. The `moderation` rate class (20/s, burst 100) is per service DID.

### Their labels

Horizon-Prism subscribes to each service's `com.atproto.label.subscribeLabels` (the endpoint and key from its DID document) and enforces its labels as it does the operator's own, in every indexing mode: `!takedown` hides an account or record, `!suspend` on an account hides it as a takedown, and `!hide` on a record collapses it. Each label's signature must verify; one that does not is kept and never applies. A `services` entry's labels apply to accounts and to records outside `tools.kryphocron.*`; a `kryphocron_services` entry's only to `tools.kryphocron.*` records, and its stream is read with Horizon-Prism's service token (`aud` its DID, `lxm` `com.atproto.label.subscribeLabels`). A label for a subject its list does not take is dropped. Views carry the operator's labels; clients read the services' labels from the services. A kryphocron post's view, served to a reader allowed to read it, also carries its `kryphocron_services` labels other than `!takedown`, `!suspend` and `!hide`, with `src` the service's DID, no `cid` or `exp`, and `cts` the view's `indexedAt`. No other answer or header carries them.

**A taken-down caller.** A signed-in request from an account under a takedown (the operator's, or a service's `!takedown` or `!suspend`) answers `400 AccountTakedown`, "Account has been suspended", on every method. The moderation methods are not refused for their caller's labels.

**Removal.** A service's `!takedown` also removes Horizon-Prism's copy: of the record, whatever its CID, or of every record the account wrote, public and kryphocron. It is not indexed again while the label stands. Others' records pointing at it stay, hidden. When the label is negated or expires, or the service is no longer configured, the subject is fetched again from its PDS. `!suspend`, `!hide` and the operator's own labels never remove.

## Feature discovery

Call `app.nearhorizon.actor.getMembership` once per session. It returns:

- `status`: `member`, `indexing` (initial indexing running; has `Retry-After`), `reindexing`, or `notEligible` (not now; may change later).
- `permissions`: `privateRead`, `privateIndexed`, `threadLens`, `umbrae`, `invites`, so a client need not derive them.
- `validForSecs`: how long the client may act on the answer.
- `features`: what this Horizon-Prism serves now. Ignore values you do not know.

The call also enrolls an eligible caller, as loading the timeline does.

| Feature | Meaning |
|---|---|
| `private` | The kryphocron read methods |
| `private.embeds` | Facets, embeds, langs, labels and audience on post views |
| `private.bookmarks` | Bookmark methods and `viewer.bookmarked` |
| `private.gates` | Threadgates and postgates on kryphocron posts |
| `private.interactions` | Counts, viewer state, likes, reposts, quotes and thread mutes on kryphocron posts |
| `private.notifications` | `listNotifications`, `getUnreadCount`, `updateSeen` |
| `private.freshIndex` | `requestRecord` answers `caughtUp`; with `true`, the caller's posts read at once |
| `private.paging` | Sealed cursors that page past unreadable posts; `filter` on `getAuthorFeed`; `getReplies` |
| `private.crossPdsReplies` | Replies under another account's audience, anchored in the thread, from any PDS |
| `private.following` | The `following` audience mode |
| `private.search` | `searchPosts` |
| `private.threadAudience` | A reply is read by its thread root's (or branch root's) audience |
| `private.mediaFilters` | `posts_with_media` and `posts_with_video` on `getAuthorFeed` |
| `private.notificationPreferences` | Notification preferences, honoured by notifications and unread counts |
| `private.unreadReasons` | `getUnreadCount` takes `reasons` |
| `private.replyContext` | Timeline and author-feed replies carry `reply` (root and parent) |
| `private.notificationSubjects` | Notifications carry `reasonSubjectPost` |
| `private.notServed` | The author's own views say when a post would be served to no reader, and why |
| `private.degraded` | Degraded signals on reads (see below) |
| `private.reindexing` | `503 Reindexing` and status `reindexing` for an interrupted member |
| `private.listBlocks` | Moderation-list blocks count as blocks |
| `private.activitySubscriptions` | Activity subscriptions and `subscribed-post` notifications |
| `private.publicRootGates` | A public root's threadgate hides the kryphocron replies it lists |
| `private.appearance` | `getAppearance` and `putAppearance` |
| `private.appearanceRetention` | A removed member's appearance kept 7 days; `releaseAppearance` |
| `private.audiences` | Audiences are held here and managed with the audience methods; audience records in repositories are ignored |
| `private.anyPds` | Posts from any PDS are served; unencoded posts are served to no one |
| `private.push` | New notifications wake devices through the configured push service; the `push` preference applies |
| `private.moderationLabels` | Kryphocron post views carry their kryphocron moderation services' labels |
| `threadLens` | Thread Lens methods are served |
| `threadLens.signedIn` | Thread Lens serves any signed-in account, not only members |
| `threadLens.hydrated` | Thread Lens views carry `servedAs`, viewer state, counts and `replyDisabled` |
| `threadLens.labelers` | Thread Lens honours `atproto-accept-labelers` |
| `threadLens.handleAnchor` | `getThread` takes a handle-form anchor and answers the DID-form `anchor`. Errors: `HandleNotFound` (400), `UpstreamFailure` (502) |
| `refract` | Refract methods are on |
| `refract.search` | `refract.searchActors` and `refract.searchActorsTypeahead` are served (listed with `refract`) |
| `refract.engagement` | `refract.getEngagement` is served (listed with `refract`) |
| `refract.searchPosts` | `refract.searchPosts` is served (listed with `refract`) |
| `plural.fronters` | Post records in views keep the plural fronters key |
| `plural.read` | `plural.getRecords` and `listMembers` are served |
| `account.systemAccounts` | The five `account.*` system-accounts methods are served, for members and non-members |
| `umbrae.read` | Umbrae is on: the `umbrae.*` labeler methods are served, and the rest while Umbrae posts are |
| `umbrae.open` | Open Umbrae is on: any signed-in account whose PDS supports spaces may use Umbrae here |
| `invites` | Member invites are on |
| `blocks.check` | `blocks.check` is served (listed with the kryphocron values) |
| `client.settings` | `settings.get` and `settings.put` are served (always listed) |
| `amp` | Horizon Amp is available to this caller |
| `music.sync` | `music.getLists` and `putLists` are served |
| `music.share` | `music.getSharedSongs` is served |

## Authentication

Horizon-Prism uses atproto service auth. The caller's PDS signs a short-lived JWT with:

- `iss`: the caller's DID;
- `aud`: `did:web:prism.example.org`, optionally with `#bsky_appview`;
- `lxm`: the method being called.

Most clients get this by calling their PDS with `atproto-proxy: did:web:prism.example.org#bsky_appview`. A client may also ask its PDS for a token and call Horizon-Prism directly. A token for one method does not work for another.

Horizon-Prism publishes its DID document at `/.well-known/did.json`, with the `#bsky_appview` and `#bsky_notif` services.

| Access | Methods |
|---|---|
| Public (no token) | Public stock reads, `resolveHandle`, `queryLabels`, `getRecord`, `poll.getPolls`, `edits.getEdits`, `plural.*`, `constellation.resolveDid`, `verification.*`. A token, if sent, must verify. `server.getPublicFeatures` reads no token. |
| Signed in | `getMembership`, `index.requestRecord`, `refract.*`, `account.*`, `poll.*` notifications, `invite.redeem`; `threadLens.*` (default) |
| Member, ready or not | Mute management; `putAppearance` (`getAppearance` and `releaseAppearance` also serve a removed member's own retained row); `settings.*`; `music.*` (with Amp); the other `invite.*`; most `umbrae.*` |
| Ready member | Other signed-in stock methods; `private.*` reads and writes; `blocks.check`; the `umbrae.*` labeler methods; `threadLens.*` when limited to members |

`GET /xrpc/_health` answers anyone with `ok` and `version`. An operator with a service token for `lxm` `_health` also gets the detail.

## Errors to handle

| Answer | Meaning | Client action |
|---|---|---|
| `401 AuthRequired` / `InvalidToken` | No token, or it did not verify | Get a fresh token |
| `400 NotEnrolled` | Caller is not a member | Call `getMembership` again |
| `400 NotReady` + `Retry-After` | Member's initial indexing is running | Retry after the hint |
| `503 Reindexing` | Member is being re-indexed after an interruption; `retryAfter` in body and header | Keep the member a member; retry |
| `503 Unavailable` | A kryphocron thread cannot be served yet; `retryAfter` in body | Retry |
| `degraded`, `retryAfter`, `unavailable` fields | Kryphocron reads are behind; the page may be incomplete. `unavailable` names the caller's own posts not yet served | Show what came back; retry later |
| `501 NotImplemented` | Not served here (deferred, or public indexing off) | Use another AppView, or hide the feature |
| `501 MethodNotImplemented` | Unknown method, or an optional family is off | Hide the feature |
| `400 NotEnabled` | Refract is off | Hide Refract |
| `403 AmpNotAllowed` | Horizon Amp is not available to this account | Hide Amp |
| `429 RateLimitExceeded` | A rate limit hit; `Retry-After` and `ratelimit-reset` | Wait, then retry |
| `502 UpstreamFailure` | An upstream lookup failed | Retry later |

After `NotEnrolled`, `NotReady`, or a 501 on a method `features` said was served, call `getMembership` again.

## Rate limits

Each request is charged to a token bucket by class: read, search, write, private, thread_lens, index_request, resolve, refract, plural, system_accounts and moderation. Anonymous calls are keyed by IP. Signed-in calls are keyed by account. A global per-IP bucket backs them all. Some costly calls take more than one token. Forwarded services have their own buckets.

Every 429 carries `Retry-After`. The operator sets all numbers in `[rate_limits]` and can move a method to another class, and can raise every per-account limit for chosen accounts. See [configuration](configuration.md).
