//! Thread and post gates on hidden posts (umbrae-sync §32.7, §32.8).
//!
//! - A `tools.umbrae.threadgate` or `tools.umbrae.postgate` is held only in
//!   a group space (the followers space included), for its author's post at
//!   its own record key. Its rules are derived into a gate row at apply,
//!   from the row as written; the row goes with its record.
//! - **Malformed gates fail closed** (§32.F): a gate held `invalid` at a
//!   post's key by its author makes the post "nobody may reply" (as
//!   `allow: []`) or "embedding disabled".
//! - **Threadgates** are read at view time, and only on a thread's root. A
//!   reply is gated for a viewer when it is hidden by the gate, or the gate
//!   has `allow` and no rule admits its author; the root's author and the
//!   viewer's own replies never are. Lists and counts drop a gated reply
//!   in SQL before any limit ([`gated_sql`]); [`admits`] is the same rule in
//!   Rust, for the backstop and `viewer.replyDisabled`. An unknown rule
//!   admits nobody.
//! - **Postgates**: a quote the gate detaches, or any quote by another
//!   account when quoting is disabled, is `#viewDetached` for everyone but
//!   its own author, and leaves the quoted post's count and notifications.
//! - **In a community space** (umbrae-communities v2 §7) a root's gate
//!   governs replies in every member's space (gate rows are keyed by the
//!   root's URI). `followerRule`, `listRule` and hidden follows admit
//!   nobody there: the row is derived with no follower flag and no lists,
//!   and `community` limits `followingRule` to public follows.
//! - Gate rows, list items and lists are never served; a served threadgate
//!   keeps only the `$type` of a `#listRule`, and a served postgate names
//!   only the viewer's own detached quotes unless the viewer is its author.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use umbrae_core::uri::SpaceRecordUri;
use umbrae_lexicons::{FOLLOWERS_SKEY, POST, POSTGATE, RULE_LIST, Record, ReplyRule, THREADGATE};

use super::engine::RowOut;

/// Whether a gate at `uri` naming `post` is where Umbrae places it: in a
/// group space (followers included), for its own author's post at its own
/// record key, in its own space.
pub(crate) fn placed(uri: &SpaceRecordUri, post: &SpaceRecordUri) -> bool {
    let space = uri.space();
    space.space_type() == umbrae::SPACE_TYPE
        && !umbrae::space::is_only_me(space)
        && post.space() == space
        && post.author() == uri.author()
        && post.collection() == POST
        && post.rkey() == uri.rkey()
}

/// One threadgate's rules, as derived.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Gate {
    /// The gated (root) post.
    pub post_uri: String,
    /// Its author.
    pub repo: String,
    /// `allow` is given: only its rules admit.
    pub has_allow: bool,
    pub mention: bool,
    pub following: bool,
    pub follower: bool,
    /// Personal-list record keys of `repo`.
    pub lists: Vec<String>,
    /// `hiddenReplies`.
    pub hidden: Vec<String>,
    /// In a community space: hidden follows admit nobody.
    pub community: bool,
}

/// One postgate, as derived.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Postgate {
    /// The gated post's author.
    pub repo: String,
    /// `#disableRule`: quoting is off.
    pub disabled: bool,
    pub detached: Vec<String>,
}

/// The gated post of a gate row: its author's post at its key, in its space.
fn gated_post(r: &RowOut) -> Option<(SpaceRecordUri, String)> {
    let uri = SpaceRecordUri::parse(&r.uri).ok()?;
    let post = uri.space().record(&r.repo, POST, &r.rkey).ok()?.to_string();
    Some((uri, post))
}

/// The record a gate row holds, re-validated from its stored value, its
/// old-form refs read as the new form.
fn record_of(uri: &SpaceRecordUri, value: &[u8]) -> Option<Record> {
    let m = super::space_uri::decode_readable(value)?;
    umbrae_lexicons::validate_record(uri, &m).ok().flatten()
}

/// A threadgate's rules: each known rule sets its flag; one added later
/// sets nothing, so it admits nobody (§32.1).
fn rules_of(post_uri: String, repo: String, g: &umbrae_lexicons::Threadgate) -> Gate {
    let mut out = Gate { post_uri, repo, has_allow: g.allow.is_some(), hidden: g.hidden_replies.iter().map(ToString::to_string).collect(), ..Gate::default() };
    for rule in g.allow.iter().flatten() {
        match rule {
            ReplyRule::Mention => out.mention = true,
            ReplyRule::Following => out.following = true,
            ReplyRule::Follower => out.follower = true,
            ReplyRule::List(k) => out.lists.push(k.clone()),
            _ => {}
        }
    }
    out
}

/// Replace the gate row of a threadgate or postgate row as written: always
/// deleted, re-derived from a `threadgate` or `postgate` row, and from a
/// malformed one as closed (§32.F). Anything else has no gate row.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn write_row(conn: &mut PgConnection, space_id: i64, r: &RowOut) -> Result<(), sqlx::Error> {
    let table = match r.collection.as_str() {
        THREADGATE => "private_umbrae_threadgates",
        POSTGATE => "private_umbrae_postgates",
        _ => return Ok(()),
    };
    sqlx::query(&format!("DELETE FROM {table} WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4"))
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .execute(&mut *conn)
        .await?;
    let Some((uri, post)) = gated_post(r) else { return Ok(()) };
    if table == "private_umbrae_threadgates" {
        let mut gate = match (r.checked, record_of(&uri, &r.value)) {
            ("threadgate", Some(Record::Threadgate(g))) => rules_of(post, r.repo.clone(), &g),
            // Malformed, misplaced or unreadable: nobody may reply.
            _ => Gate { post_uri: post, repo: r.repo.clone(), has_allow: true, ..Gate::default() },
        };
        // The app holds no followers space or lists for a community: those
        // rules admit nobody (fail closed).
        if umbrae::space::is_community_space(uri.space()) {
            gate.community = true;
            gate.follower = false;
            gate.lists.clear();
        }
        sqlx::query(
            "INSERT INTO private_umbrae_threadgates (space_id, repo, collection, rkey, post_uri, has_allow, mention, following, follower, lists, hidden, community) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT DO NOTHING",
        )
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .bind(&gate.post_uri)
        .bind(gate.has_allow)
        .bind(gate.mention)
        .bind(gate.following)
        .bind(gate.follower)
        .bind(&gate.lists)
        .bind(&gate.hidden)
        .bind(gate.community)
        .execute(&mut *conn)
        .await?;
    } else {
        let (disabled, detached) = match (r.checked, record_of(&uri, &r.value)) {
            ("postgate", Some(Record::Postgate(g))) => (g.disable_quotes, g.detached_embedding_uris.iter().map(ToString::to_string).collect()),
            // Malformed, misplaced or unreadable: embedding disabled.
            _ => (true, Vec::new()),
        };
        sqlx::query(
            "INSERT INTO private_umbrae_postgates (space_id, repo, collection, rkey, post_uri, disabled, detached) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
        )
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .bind(&post)
        .bind(disabled)
        .bind(&detached)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// SQL: a space's freshness, for a `private_spaces` alias.
fn fresh(alias: &str, stale_mins: u32) -> String {
    format!("NOT {alias}.deleted AND NOT {alias}.pending AND {alias}.synced_at >= now() - make_interval(mins => {stale_mins})")
}

/// SQL: the threadgate row `g` is on a root, so it applies: its post is
/// not held as a reply.
fn on_root(g: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM private_space_records gp WHERE (gp.space_id, gp.repo, gp.collection, gp.rkey) = ({g}.space_id, {g}.repo, '{POST}', {g}.rkey) \
           AND gp.reply_root IS NOT NULL)"
    )
}

/// SQL: some rule of gate `g` admits the account `r` (a DID expression).
fn admits_sql(g: &str, r: &str, stale_mins: u32) -> String {
    let followers = format!("'{}' || {g}.repo || '/{}/{FOLLOWERS_SKEY}'", umbrae_core::uri::SPACE_URI_PREFIX, umbrae::SPACE_TYPE);
    format!(
        "(({g}.mention AND EXISTS (SELECT 1 FROM private_space_mentions gm WHERE gm.mentioned_did = {r} AND gm.uri = {g}.post_uri)) \
          OR ({g}.following AND ((NOT {g}.community AND EXISTS (SELECT 1 FROM private_spaces gs JOIN private_space_records gf ON gf.space_id = gs.id \
               WHERE gs.authority = {g}.repo AND gs.kind = 'only_me' AND {} \
                 AND gf.checked = 'follow' AND gf.repo = {g}.repo AND gf.reply_parent = {r})) \
             OR {})) \
          OR ({g}.follower AND EXISTS (SELECT 1 FROM private_spaces gs JOIN private_space_members gsm ON gsm.space_id = gs.id \
               WHERE gs.uri = {followers} AND gs.authority = {g}.repo AND gs.policy_ok AND {} AND gsm.did = {r} AND gsm.can_read)) \
          OR EXISTS (SELECT 1 FROM private_umbrae_list_items gl WHERE gl.owner = {g}.repo AND gl.subject = {r} AND gl.list_rkey = ANY({g}.lists)))",
        fresh("gs", stale_mins),
        super::super::schema::follow_edge(&format!("{g}.repo"), r),
        fresh("gs", stale_mins),
    )
}

/// SQL: the reply with author `repo`, URI `uri` and root `root` (column
/// expressions) is gated for `viewer` (a placeholder) by its root's
/// threadgate: not by the root's author, not the viewer's own, and either
/// hidden by the gate or not admitted by its `allow`.
pub(crate) fn gated_sql(repo: &str, uri: &str, root: &str, viewer: &str, stale_mins: u32) -> String {
    format!(
        "EXISTS (SELECT 1 FROM private_umbrae_threadgates g WHERE g.post_uri = {root} AND {repo} <> g.repo AND {repo} <> {viewer} AND {} \
           AND ({uri} = ANY(g.hidden) OR (g.has_allow AND NOT {})))",
        on_root("g"),
        admits_sql("g", repo, stale_mins)
    )
}

/// SQL: the quote with author `repo` and URI `uri` of `quote` (column
/// expressions) is detached for `viewer` (a placeholder) by the quoted
/// post's postgate.
pub(crate) fn detached_sql(repo: &str, uri: &str, quote: &str, viewer: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM private_umbrae_postgates pg WHERE pg.post_uri = {quote} AND {repo} <> {viewer} \
           AND ({uri} = ANY(pg.detached) OR (pg.disabled AND {repo} <> pg.repo)))"
    )
}

/// What [`admits`] reads, for some gates and some accounts: one batched
/// load per request.
#[derive(Debug, Clone, Default)]
pub(crate) struct Inputs {
    /// `(post, did)`: the root mentions the account.
    mentions: HashSet<(String, String)>,
    /// `(author, did)`: the author follows the account in public.
    follows: HashSet<(String, String)>,
    /// `(author, did)`: the author follows the account in hidden.
    hidden_follows: HashSet<(String, String)>,
    /// `(author, did)`: a reading member of the author's followers space.
    followers: HashSet<(String, String)>,
    /// `(author, list rkey, did)`: on one of the author's personal lists.
    lists: HashSet<(String, String, String)>,
}

impl Inputs {
    /// Load what `gates` need to judge `actors`, held fresh within
    /// `stale_mins`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load(pool: &PgPool, gates: &[&Gate], actors: &[String], stale_mins: u32) -> Result<Self, sqlx::Error> {
        let mut out = Self::default();
        let gates: Vec<&&Gate> = gates.iter().filter(|g| g.has_allow).collect();
        if gates.is_empty() || actors.is_empty() {
            return Ok(out);
        }
        let mut authors: Vec<String> = gates.iter().map(|g| g.repo.clone()).collect();
        authors.sort();
        authors.dedup();
        let mut actors = actors.to_vec();
        actors.sort();
        actors.dedup();
        let stale = i32::try_from(stale_mins).unwrap_or(i32::MAX);
        if gates.iter().any(|g| g.mention) {
            let posts: Vec<String> = gates.iter().filter(|g| g.mention).map(|g| g.post_uri.clone()).collect();
            out.mentions = sqlx::query_as("SELECT uri, mentioned_did FROM private_space_mentions WHERE uri = ANY($1) AND mentioned_did = ANY($2)")
                .bind(&posts)
                .bind(&actors)
                .fetch_all(pool)
                .await?
                .into_iter()
                .collect();
        }
        if gates.iter().any(|g| g.following) {
            let hidden: Vec<(String, String)> = sqlx::query_as(
                "SELECT gs.authority, gf.reply_parent FROM private_spaces gs JOIN private_space_records gf ON gf.space_id = gs.id \
                 WHERE gs.authority = ANY($1) AND gs.kind = 'only_me' AND NOT gs.deleted AND NOT gs.pending \
                   AND gs.synced_at >= now() - make_interval(mins => $3) \
                   AND gf.checked = 'follow' AND gf.repo = gs.authority AND gf.reply_parent = ANY($2)",
            )
            .bind(&authors)
            .bind(&actors)
            .bind(stale)
            .fetch_all(pool)
            .await?;
            out.hidden_follows.extend(hidden);
            let (a, b): (Vec<String>, Vec<String>) = authors.iter().flat_map(|a| actors.iter().map(move |r| (a.clone(), r.clone()))).unzip();
            let public: Vec<(String, String)> = sqlx::query_as(&format!(
                "SELECT p.a, p.b FROM unnest($1::text[], $2::text[]) AS p (a, b) WHERE {}",
                super::super::schema::follow_edge("p.a", "p.b")
            ))
            .bind(&a)
            .bind(&b)
            .fetch_all(pool)
            .await?;
            out.follows.extend(public);
        }
        if gates.iter().any(|g| g.follower) {
            let spaces: Vec<String> = authors.iter().filter_map(|a| umbrae::space::followers_space(a).ok()).map(|s| s.to_string()).collect();
            out.followers = sqlx::query_as(
                "SELECT gs.authority, gsm.did FROM private_spaces gs JOIN private_space_members gsm ON gsm.space_id = gs.id \
                 WHERE gs.uri = ANY($1) AND gs.policy_ok AND NOT gs.deleted AND NOT gs.pending \
                   AND gs.synced_at >= now() - make_interval(mins => $3) AND gsm.can_read AND gsm.did = ANY($2)",
            )
            .bind(&spaces)
            .bind(&actors)
            .bind(stale)
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect();
        }
        if gates.iter().any(|g| !g.lists.is_empty()) {
            out.lists = sqlx::query_as("SELECT owner, list_rkey, subject FROM private_umbrae_list_items WHERE owner = ANY($1) AND subject = ANY($2)")
                .bind(&authors)
                .bind(&actors)
                .fetch_all(pool)
                .await?
                .into_iter()
                .collect();
        }
        Ok(out)
    }
}

/// Whether gate `g` lets account `r` reply, by the library's evaluation
/// (`umbrae::app::gate_admits`): the root's author always; with no `allow`,
/// anyone who can see the post; else only an account some rule admits (an
/// empty `allow`, or one of rule types this build doesn't know, admits
/// nobody). A root whose URI doesn't parse admits only its author.
pub(crate) fn admits(r: &str, g: &Gate, i: &Inputs) -> bool {
    if r == g.repo || !g.has_allow {
        return true;
    }
    let Ok(root) = SpaceRecordUri::parse(&g.post_uri) else { return false };
    let mut rules = Vec::new();
    if g.mention {
        rules.push(ReplyRule::Mention);
    }
    if g.following {
        rules.push(ReplyRule::Following);
    }
    if g.follower {
        rules.push(ReplyRule::Follower);
    }
    rules.extend(g.lists.iter().cloned().map(ReplyRule::List));
    let gate = umbrae_lexicons::Threadgate { post: root.clone(), allow: g.has_allow.then_some(rules), hidden_replies: Vec::new(), created_at: String::new() };
    let pair = (g.repo.clone(), r.to_string());
    umbrae::app::gate_admits(r, &root, Some(&gate), |rule| match rule {
        ReplyRule::Mention => i.mentions.contains(&(g.post_uri.clone(), r.to_string())),
        ReplyRule::Following => i.follows.contains(&pair) || (!g.community && i.hidden_follows.contains(&pair)),
        ReplyRule::Follower => i.followers.contains(&pair),
        ReplyRule::List(l) => i.lists.contains(&(g.repo.clone(), l.clone(), r.to_string())),
        _ => false,
    })
}

/// Whether the reply `uri` by `repo` under gate `g` is gated for `viewer`:
/// [`gated_sql`] in Rust.
pub(crate) fn gated(repo: &str, uri: &str, g: &Gate, viewer: &str, i: &Inputs) -> bool {
    repo != g.repo && repo != viewer && (g.hidden.iter().any(|h| h == uri) || !admits(repo, g, i))
}

/// Whether the quote `uri` by `repo` of a post with postgate `p` is
/// detached for `viewer`: [`detached_sql`] in Rust.
pub(crate) fn detached(repo: &str, uri: &str, p: &Postgate, viewer: &str) -> bool {
    repo != viewer && (p.detached.iter().any(|d| d == uri) || (p.disabled && repo != p.repo))
}

/// The threadgates on the roots of `posts` that apply (the gated post is
/// not a reply), by gated post: one statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn gates_for(pool: &PgPool, posts: &[String]) -> Result<HashMap<String, Gate>, sqlx::Error> {
    if posts.is_empty() {
        return Ok(HashMap::new());
    }
    type GateRow = (String, String, bool, bool, bool, bool, Vec<String>, Vec<String>, bool);
    let rows: Vec<GateRow> = sqlx::query_as(&format!(
        "SELECT g.post_uri, g.repo, g.has_allow, g.mention, g.following, g.follower, g.lists, g.hidden, g.community FROM private_umbrae_threadgates g \
         WHERE g.post_uri = ANY($1) AND {}",
        on_root("g")
    ))
    .bind(posts)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(post_uri, repo, has_allow, mention, following, follower, lists, hidden, community)| (post_uri.clone(), Gate { post_uri, repo, has_allow, mention, following, follower, lists, hidden, community }))
        .collect())
}

/// The postgates of `posts`, by gated post: one statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn postgates_for(pool: &PgPool, posts: &[String]) -> Result<HashMap<String, Postgate>, sqlx::Error> {
    if posts.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, String, bool, Vec<String>)> =
        sqlx::query_as("SELECT post_uri, repo, disabled, detached FROM private_umbrae_postgates WHERE post_uri = ANY($1)").bind(posts).fetch_all(pool).await?;
    Ok(rows.into_iter().map(|(post, repo, disabled, detached)| (post, Postgate { repo, disabled, detached })).collect())
}

/// `app.bsky.embed.record#viewDetached` for a quote of `uri` its postgate
/// detaches.
pub(crate) fn view_detached(uri: &str) -> Value {
    json!({"$type": "app.bsky.embed.record#viewDetached", "uri": uri, "detached": true})
}

/// A threadgate's value as served: every `#listRule` keeps only its
/// `$type`, so no personal-list key is ever sent (§32.E).
pub(crate) fn served_record(mut record: Value) -> Value {
    if let Some(rules) = record.get_mut("allow").and_then(Value::as_array_mut) {
        for rule in rules {
            if rule.get("$type").and_then(Value::as_str) == Some(RULE_LIST) {
                *rule = json!({"$type": RULE_LIST});
            }
        }
    }
    record
}

/// A postgate's value as served: to anyone but the post's `author`, its
/// `detachedEmbeddingUris` keep only `viewer`'s own quotes, so no other
/// account's quote is named.
pub(crate) fn served_postgate(mut record: Value, author: &str, viewer: &str) -> Value {
    if viewer != author
        && let Some(uris) = record.get_mut("detachedEmbeddingUris").and_then(Value::as_array_mut)
    {
        uris.retain(|u| u.as_str().and_then(|u| SpaceRecordUri::parse(u).ok()).is_some_and(|u| u.author() == viewer));
    }
    record
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT: &str = "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.post/3mbaaaaaaaaa2";

    fn gate(allow: bool) -> Gate {
        Gate { post_uri: ROOT.into(), repo: "a".into(), has_allow: allow, ..Gate::default() }
    }

    /// The rule in Rust: the root's author and no `allow` always pass; an
    /// empty `allow` admits nobody; each rule admits its own; hidden
    /// replies are gated whatever the rules, but never for their author.
    #[test]
    fn the_rule() {
        let mut i = Inputs::default();
        assert!(admits("x", &gate(false), &i) && admits("a", &gate(true), &i) && !admits("x", &gate(true), &i));
        let mut g = gate(true);
        g.mention = true;
        i.mentions.insert((ROOT.into(), "m".into()));
        g.following = true;
        i.follows.insert(("a".into(), "f".into()));
        g.follower = true;
        i.followers.insert(("a".into(), "w".into()));
        g.lists = vec!["l1".into()];
        i.lists.insert(("a".into(), "l1".into(), "l".into()));
        i.lists.insert(("a".into(), "l2".into(), "z".into()));
        for r in ["m", "f", "w", "l"] {
            assert!(admits(r, &g, &i), "{r}");
        }
        assert!(!admits("z", &g, &i), "another list of the author's admits nobody");
        g.hidden = vec!["h".into()];
        assert!(gated("m", "h", &g, "v", &i) && !gated("m", "h", &g, "m", &i) && !gated("a", "h", &g, "v", &i));
        assert!(gated("z", "r", &g, "v", &i) && !gated("m", "r", &g, "v", &i));
        let p = Postgate { repo: "a".into(), disabled: true, detached: vec!["q".into()] };
        assert!(detached("b", "q2", &p, "v") && !detached("b", "q2", &p, "b") && !detached("a", "q3", &p, "v"));
        assert!(detached("a", "q", &p, "v"), "a detached URI is detached even when by the author");
    }

    /// Umbrae v0.11.0: a rule type this build doesn't know no longer voids
    /// a gate. The threadgate stays, its known rules admit as ever and the
    /// unknown one admits nobody; a postgate's unknown rule disables
    /// nothing.
    #[test]
    fn unknown_rules_keep_the_gate() {
        let space = umbrae::space::group_space("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "3mbbbbbbbbbb2").expect("space");
        let author = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        let post = space.record(author, POST, "3mbaaaaaaaaa2").expect("post");
        let tg = space.record(author, THREADGATE, "3mbaaaaaaaaa2").expect("gate");
        let value = json!({"$type": THREADGATE, "post": post.to_string(), "createdAt": "2026-11-14T10:00:00.000Z",
            "allow": [{"$type": "tools.umbrae.threadgate#laterRule"}, {"$type": "tools.umbrae.threadgate#mentionRule"}]});
        let m = umbrae_sync::json::to_map(&value).expect("map");
        let Ok(Some(Record::Threadgate(g))) = umbrae_lexicons::validate_record(&tg, &m) else { panic!("the gate stays valid") };
        let derived = rules_of(post.to_string(), author.into(), &g);
        assert!(derived.has_allow && derived.mention && !derived.following && !derived.follower && derived.lists.is_empty());
        let mut i = Inputs::default();
        i.mentions.insert((post.to_string(), "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm".into()));
        assert!(admits("did:plc:mmmmmmmmmmmmmmmmmmmmmmmm", &derived, &i), "the known rule admits");
        assert!(!admits("did:plc:zzzzzzzzzzzzzzzzzzzzzzzz", &derived, &i), "the unknown one admits nobody");
        assert!(admits(author, &derived, &i), "the root's author always");
        let only = json!({"$type": THREADGATE, "post": post.to_string(), "createdAt": "2026-11-14T10:00:00.000Z", "allow": [{"$type": "tools.umbrae.threadgate#laterRule"}]});
        let Ok(Some(Record::Threadgate(g))) = umbrae_lexicons::validate_record(&tg, &umbrae_sync::json::to_map(&only).expect("map")) else { panic!("valid") };
        let derived = rules_of(post.to_string(), author.into(), &g);
        assert!(derived.has_allow && !admits("did:plc:mmmmmmmmmmmmmmmmmmmmmmmm", &derived, &i), "an unknown rule alone: nobody but the author");
        let pg = space.record(author, POSTGATE, "3mbaaaaaaaaa2").expect("postgate");
        let value = json!({"$type": POSTGATE, "post": post.to_string(), "createdAt": "2026-11-14T10:00:00.000Z", "embeddingRules": [{"$type": "tools.umbrae.postgate#laterRule"}]});
        let Ok(Some(Record::Postgate(p))) = umbrae_lexicons::validate_record(&pg, &umbrae_sync::json::to_map(&value).expect("map")) else { panic!("the postgate stays valid") };
        assert!(!p.disable_quotes, "an unknown rule disables nothing");
    }

    /// A served threadgate keeps only a list rule's type.
    #[test]
    fn list_rules_are_stripped() {
        let record = json!({"$type": THREADGATE, "allow": [{"$type": RULE_LIST, "list": "3mbaaaaaaaaa2"}, {"$type": "tools.umbrae.threadgate#mentionRule"}]});
        assert_eq!(served_record(record)["allow"], json!([{"$type": RULE_LIST}, {"$type": "tools.umbrae.threadgate#mentionRule"}]));
    }
}
