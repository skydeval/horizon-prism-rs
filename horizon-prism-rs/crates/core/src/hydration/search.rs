//! Post search (design-v3 §9.0 – §9.2): `app.bsky.feed.searchPosts` and
//! `app.bsky.feed.searchPostsV2`, two parameter parsers over one query
//! builder (locked decision 34).
//!
//! - **Corpus:** rows of `post_search` (beside their `posts` rows) whose
//!   author is in scope. Private-tier posts are never in `posts`.
//! - **Text:** `search_tsv @@ websearch_to_tsquery('simple', text)`, which
//!   accepts quoted phrases, `OR` and `-term` and never raises on input.
//! - **Inline operators** in the text (`from:`, `to:`, `mentions:`,
//!   `lang:`, `domain:`, `since:`, `until:`, `#tag`) are taken out of it
//!   and joined to the explicit parameters with AND.
//! - **Handles resolve locally only**: search never makes an outbound
//!   lookup. A handle that does not resolve matches nothing.
//! - **Private-tier values** in a filter are decided from the collection
//!   alone, so a search cannot tell whether a private URI is referenced.
//! - **Budget:** one transaction under a statement timeout; `hitsTotal`
//!   after the page, under a savepoint with a timeout of its own.
//!
//! The viewer's own mutes and blocks are applied in the query, and again
//! with inbound list blocks and the moderation gate after hydration, so a
//! page can be shorter than its limit. The cursor follows the scan.

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::{Acquire, Postgres, QueryBuilder};

use super::feed::{local_cursor, parse_local_cursor};
use super::normalize::is_private_uri;
use super::{APPLIES, CountMode, HydrationError, Hydrator, PublicEmit, ViewError, ViewResult, Viewer};
use crate::config::CountsSource;
use crate::db::locks::uri_author;
use crate::firehose::extract::{normalize_domain, normalize_tag, normalize_url};
use crate::moderation::Gate;
use crate::xrpc::pools::Requester;

/// `search_timeout_total{endpoint}`: searches stopped by the statement
/// timeout.
pub const METRIC_TIMEOUT: &str = "search_timeout_total";
/// `search_duration_seconds{endpoint}`: how long a search's query ran,
/// timed-out queries included (§14.2).
pub const METRIC_DURATION: &str = "search_duration_seconds";

/// The lexicon's error for a query that cannot be run.
const BAD_QUERY: &str = "BadQueryString";

fn bad(message: impl Into<String>) -> ViewError {
    ViewError::new(BAD_QUERY, message)
}

/// Whether a database error is the statement timeout (SQLSTATE `57014`).
pub(crate) fn timed_out(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(db) if db.code().as_deref() == Some("57014"))
}

/// Start a search's budget in `conn`'s transaction. `SET LOCAL` cannot
/// take a bind parameter and does nothing outside a transaction, so
/// `set_config` is used, with the value bound as text.
pub(crate) async fn set_timeout(conn: &mut sqlx::PgConnection, ms: u64) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(ms.to_string())
        .execute(conn)
        .await
        .map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sort {
    Latest,
    Top,
}

/// How an array column is matched against the values given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Match {
    /// The row holds every value.
    All,
    /// The row holds at least one.
    Any,
    /// The row holds none; a row with no array is kept.
    None,
}

/// The records a reference filter names: by key when whole, by text when
/// odd. A whole URI whose ids are not known names no stored reference.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Refs {
    authors: Vec<i32>,
    colls: Vec<i16>,
    rkeys: Vec<i64>,
    raws: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Filter {
    Text(String),
    Authors(Vec<String>),
    NotAuthors(Vec<String>),
    Array(&'static str, Match, Vec<String>),
    /// The mentioned accounts, by id.
    Mentions(Match, Vec<i32>),
    Quotes(Refs),
    NotQuotes(Refs),
    HasMedia,
    HasVideo,
    ReplyParent(Refs),
    /// The root's references, and the root itself by key.
    ThreadRoot(Refs),
    RepliesOnly,
    NoReplies,
    Following,
    /// A filter no row can meet.
    Nothing,
}

impl Filter {
    /// Whether the filter reads the post row beside the search row.
    fn reads_post(&self) -> bool {
        matches!(
            self,
            Self::Quotes(_) | Self::NotQuotes(_) | Self::HasMedia | Self::HasVideo | Self::ReplyParent(_) | Self::ThreadRoot(_) | Self::RepliesOnly | Self::NoReplies
        )
    }
}

/// Push a match of the post row `p`'s reference `column` (root, parent or
/// quote, odd slot `slot`) against `refs`.
fn push_refs(qb: &mut QueryBuilder<'_, Postgres>, column: &str, slot: crate::db::ids::Slot, refs: &Refs) {
    qb.push(format!("((p.{column}_author, p.{column}_coll, p.{column}_rkey) IN (SELECT * FROM unnest("));
    qb.push_bind(refs.authors.clone()).push("::int[], ").push_bind(refs.colls.clone()).push("::smallint[], ");
    qb.push_bind(refs.rkeys.clone()).push("::bigint[]))");
    qb.push(format!(
        " OR (p.{column}_coll = 0 AND EXISTS (SELECT 1 FROM odd_refs o WHERE o.tbl = 1 AND o.author = p.author \
           AND o.rkey = p.rkey AND o.slot = {} AND o.raw = ANY(",
        slot.id()
    ));
    qb.push_bind(refs.raws.clone()).push("))))");
}

/// A page of matches: the posts in order, the next cursor, and how many
/// match in all when that is known.
#[derive(Debug, Clone, Default)]
pub struct FoundPosts {
    pub uris: Vec<String>,
    pub cursor: Option<String>,
    pub hits: Option<i64>,
}

/// The parameters of either endpoint, as the handler read them. V1's
/// single-valued parameters arrive as arrays of one.
#[derive(Debug, Clone, Default)]
pub struct PostSearchParams {
    pub v2: bool,
    pub query: Option<String>,
    pub sort: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub all_time: bool,
    pub authors: Vec<String>,
    pub exclude_authors: Vec<String>,
    pub mentions: Vec<String>,
    pub exclude_mentions: Vec<String>,
    pub domains: Vec<String>,
    pub exclude_domains: Vec<String>,
    pub urls: Vec<String>,
    pub exclude_urls: Vec<String>,
    pub embedded: Vec<String>,
    pub exclude_embedded: Vec<String>,
    pub hashtags: Vec<String>,
    pub exclude_hashtags: Vec<String>,
    pub languages: Vec<String>,
    pub exclude_languages: Vec<String>,
    pub has_media: bool,
    pub has_video: bool,
    pub reply_parent: Option<String>,
    pub thread_root: Option<String>,
    pub replies_only: bool,
    pub exclude_replies: bool,
    pub following: bool,
    pub limit: u32,
    pub cursor: Option<String>,
}

/// One array column's filters: the column, the values to include, the
/// inline operator values, the values to exclude, how the include
/// matches, and how a value is normalized.
type ArrayFilter<'a> = (&'static str, &'a [String], &'a [String], &'a [String], Match, &'a dyn Fn(&str) -> Option<String>);

/// A search ready to run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Plan {
    filters: Vec<Filter>,
    sort: Sort,
    /// Inclusive lower bound on `created_at`.
    since: Option<DateTime<Utc>>,
    /// Exclusive upper bound.
    until: Option<DateTime<Utc>>,
}

/// The query text split at whitespace, a quoted phrase kept whole.
fn tokens(query: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for c in query.chars() {
        if c == '"' {
            quoted = !quoted;
            current.push(c);
        } else if c.is_whitespace() && !quoted {
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
            }
        } else {
            current.push(c);
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

/// A `since` or `until` value: an RFC 3339 datetime, a datetime with no
/// timezone (taken as UTC), or a date alone (00:00 UTC).
fn date(raw: &str) -> Option<DateTime<Utc>> {
    let raw = raw.trim();
    if let Ok(t) = DateTime::parse_from_rfc3339(raw) {
        return Some(t.with_timezone(&Utc));
    }
    if let Ok(t) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f") {
        return Some(t.and_utc());
    }
    NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok()?.and_hms_opt(0, 0, 0).map(|t| t.and_utc())
}

/// Whether `raw` is a DID or a handle by syntax.
fn is_identifier(raw: &str) -> bool {
    let raw = raw.trim_start_matches('@');
    proto_blue::syntax::Did::is_valid(raw) || proto_blue::syntax::Handle::is_valid(raw)
}

/// What the query text holds beside its words.
#[derive(Debug, Default, PartialEq, Eq)]
struct Operators {
    words: Vec<String>,
    from: Vec<String>,
    mentions: Vec<String>,
    langs: Vec<String>,
    domains: Vec<String>,
    tags: Vec<String>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
}

/// Take the inline operators out of the query text. A malformed operator
/// value is the lexicon's `BadQueryString`.
fn operators(query: &str) -> Result<Operators, ViewError> {
    let mut out = Operators::default();
    for token in tokens(query) {
        if let Some(tag) = token.strip_prefix('#').and_then(normalize_tag) {
            out.tags.push(tag);
            continue;
        }
        let operator = (!token.starts_with('"')).then(|| token.split_once(':')).flatten();
        let Some((key, value)) = operator else {
            out.words.push(token);
            continue;
        };
        let malformed = || bad(format!("malformed operator: {key}:{value}"));
        match key.to_ascii_lowercase().as_str() {
            "from" | "to" | "mentions" => {
                if !is_identifier(value) {
                    return Err(malformed());
                }
                let list = if key.eq_ignore_ascii_case("from") { &mut out.from } else { &mut out.mentions };
                list.push(value.to_string());
            }
            "lang" => {
                if value.is_empty() || !value.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
                    return Err(malformed());
                }
                out.langs.push(value.to_ascii_lowercase());
            }
            "domain" => out.domains.push(normalize_domain(value).filter(|_| !value.is_empty()).ok_or_else(malformed)?),
            "since" => {
                let at = date(value).ok_or_else(malformed)?;
                out.since = Some(out.since.map_or(at, |s| s.max(at)));
            }
            "until" => {
                let at = date(value).ok_or_else(malformed)?;
                out.until = Some(out.until.map_or(at, |u| u.min(at)));
            }
            _ => out.words.push(token),
        }
    }
    Ok(out)
}

/// The viewer's own mutes and blocks as a condition on `n` (whose author's
/// DID is `n.author_did`), with the viewer as `$1`: a full mute, a block
/// either way, and a list mute or list block of the viewer's that applies.
pub(super) fn viewer_exclusions() -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM mutes m WHERE m.viewer_did = $1 AND m.subject_did = n.author_did AND m.scope = 'full') \
         AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.author = (SELECT id FROM dids WHERE did = $1) \
                         AND b.subject = (SELECT id FROM dids WHERE did = n.author_did)) \
         AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.author = (SELECT id FROM dids WHERE did = n.author_did) \
                         AND b.subject = (SELECT id FROM dids WHERE did = $1)) \
         AND NOT EXISTS (SELECT 1 FROM list_references r \
                         JOIN subscribed_lists l ON l.list_uri = r.list_uri \
                         JOIN subscribed_list_items i ON i.list_uri = r.list_uri \
                         WHERE r.member_did = $1 AND i.subject_did = n.author_did AND {APPLIES} AND NOT {follows})",
        follows = crate::private_contract::sql::subscriber_follows("$1", "n.author_did"),
    )
}

impl Plan {
    /// ` FROM … n WHERE …`: the corpus, the exclusions and the filters. `n`
    /// is the search row with its author's DID (`author_did`), and `p` the
    /// post row beside it when a filter reads one. The viewer is the first
    /// bind, which the exclusions and `following` name as `$1`; so this must
    /// be the first thing that binds. The authors are those in S, or those of
    /// `only` when given.
    fn push_from(&self, qb: &mut QueryBuilder<'_, Postgres>, viewer: Option<&str>, anonymous: bool, relays: &[String], only: Option<&[String]>) {
        qb.push(" FROM (SELECT s.*, d.did AS author_did FROM post_search s JOIN dids d ON d.id = s.author) n");
        if self.filters.iter().any(Filter::reads_post) {
            qb.push(" JOIN posts p ON p.author = n.author AND p.rkey = n.rkey");
        }
        qb.push(" WHERE (");
        qb.push_bind(viewer.map(str::to_string));
        qb.push("::text IS NULL OR (").push(viewer_exclusions()).push("))");
        match only {
            Some(dids) => {
                qb.push(" AND n.author = ANY(ARRAY(SELECT x.id FROM dids x WHERE x.did = ANY(").push_bind(dids.to_vec()).push(")))");
            }
            None => {
                qb.push(" AND EXISTS (SELECT 1 FROM scope_dids s WHERE s.did = n.author_did)");
            }
        }
        qb.push(" AND NOT ");
        crate::moderation::push_hidden_status(
            qb,
            "EXISTS (SELECT 1 FROM actors a WHERE a.id = n.author AND a.account_status <> 'active')",
            "n.author",
            "n.author_did",
            relays.to_vec(),
        );
        if anonymous {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM actors a WHERE a.id = n.author AND '!no-unauthenticated' = ANY(a.self_labels))");
        }
        if let Some(since) = self.since {
            qb.push(" AND n.created_at >= ").push_bind(since);
        }
        if let Some(until) = self.until {
            qb.push(" AND n.created_at < ").push_bind(until);
        }
        for filter in &self.filters {
            qb.push(" AND ");
            match filter {
                Filter::Text(text) => {
                    qb.push("n.search_tsv @@ websearch_to_tsquery('simple', ").push_bind(text.clone()).push(")");
                }
                Filter::Authors(dids) => {
                    qb.push("n.author = ANY(ARRAY(SELECT x.id FROM dids x WHERE x.did = ANY(").push_bind(dids.clone()).push(")))");
                }
                Filter::NotAuthors(dids) => {
                    qb.push("n.author <> ALL(ARRAY(SELECT x.id FROM dids x WHERE x.did = ANY(").push_bind(dids.clone()).push(")))");
                }
                Filter::Array(column, Match::All, values) => {
                    qb.push(format!("n.{column} @> ")).push_bind(values.clone());
                }
                Filter::Array(column, Match::Any, values) => {
                    qb.push(format!("n.{column} && ")).push_bind(values.clone());
                }
                // `NOT (x && arr)` is NULL for a row with no array, which
                // would drop the row.
                Filter::Array(column, Match::None, values) => {
                    qb.push(format!("NOT COALESCE(n.{column} && ")).push_bind(values.clone()).push(", false)");
                }
                Filter::Mentions(Match::All, ids) => {
                    qb.push("n.mention_ids @> ").push_bind(ids.clone()).push("::int[]");
                }
                Filter::Mentions(Match::Any, ids) => {
                    qb.push("n.mention_ids && ").push_bind(ids.clone()).push("::int[]");
                }
                Filter::Mentions(Match::None, ids) => {
                    qb.push("NOT COALESCE(n.mention_ids && ").push_bind(ids.clone()).push("::int[], false)");
                }
                Filter::Quotes(refs) => push_refs(qb, "quote", crate::db::ids::Slot::Quote, refs),
                Filter::NotQuotes(refs) => {
                    qb.push("NOT COALESCE(");
                    push_refs(qb, "quote", crate::db::ids::Slot::Quote, refs);
                    qb.push(", false)");
                }
                Filter::HasMedia => {
                    qb.push("p.embed_kind = ANY(").push_bind(crate::db::posts::ANY_MEDIA_KINDS.to_vec()).push(")");
                }
                Filter::HasVideo => {
                    qb.push("p.embed_kind = ANY(").push_bind(crate::db::posts::VIDEO_KINDS.to_vec()).push(")");
                }
                Filter::ReplyParent(refs) => push_refs(qb, "parent", crate::db::ids::Slot::Parent, refs),
                Filter::ThreadRoot(refs) => {
                    qb.push("(");
                    push_refs(qb, "root", crate::db::ids::Slot::Root, refs);
                    qb.push(" OR (1::smallint, p.author, p.rkey) IN (SELECT * FROM unnest(");
                    qb.push_bind(refs.colls.clone()).push("::smallint[], ").push_bind(refs.authors.clone()).push("::int[], ");
                    qb.push_bind(refs.rkeys.clone()).push("::bigint[])))");
                }
                Filter::RepliesOnly => {
                    qb.push("p.parent_coll IS NOT NULL");
                }
                Filter::NoReplies => {
                    qb.push("p.parent_coll IS NULL");
                }
                Filter::Following => {
                    qb.push("n.author IN (SELECT f.subject FROM follows f WHERE f.author = (SELECT id FROM dids WHERE did = $1))");
                }
                Filter::Nothing => {
                    qb.push("false");
                }
            }
        }
    }

    fn text(&self) -> Option<&str> {
        self.filters.iter().find_map(|f| match f {
            Filter::Text(text) => Some(text.as_str()),
            _ => None,
        })
    }
}

impl Hydrator {
    /// The DIDs that `identifiers` (DIDs or handles) name, resolved from
    /// this AppView's own rows only: a handle counts when its account is in
    /// scope or a member (design-v3 §9.0 "Handle resolution"). One that
    /// does not resolve is left out. A value that is neither a DID nor a
    /// handle is `InvalidRequest`.
    async fn local_dids(&self, identifiers: &[String]) -> Result<Result<Vec<String>, ViewError>, sqlx::Error> {
        let mut dids: Vec<String> = Vec::new();
        let mut handles: Vec<String> = Vec::new();
        for raw in identifiers {
            let ident = raw.trim().trim_start_matches('@');
            if proto_blue::syntax::Did::is_valid(ident) {
                dids.push(ident.to_string());
            } else if proto_blue::syntax::Handle::is_valid(ident) {
                handles.push(ident.to_ascii_lowercase());
            } else {
                return Ok(Err(ViewError::new("InvalidRequest", format!("{raw:?} is not a DID or a handle"))));
            }
        }
        if !handles.is_empty() {
            let found: Vec<String> = sqlx::query_scalar(
                "SELECT ad.did FROM actors a JOIN dids ad ON ad.id = a.id WHERE a.handle = ANY($1) \
                   AND (EXISTS (SELECT 1 FROM scope_dids s WHERE s.did = ad.did) \
                     OR EXISTS (SELECT 1 FROM members m WHERE m.did = ad.did) \
                     OR EXISTS (SELECT 1 FROM refract_dids r WHERE r.did = ad.did AND r.state IN ('restored', 'grace')))",
            )
            .bind(&handles)
            .fetch_all(self.pool())
            .await?;
            dids.extend(found);
        }
        dids.sort();
        dids.dedup();
        Ok(Ok(dids))
    }

    /// The account ids of `dids` that have one.
    async fn known_ids(&self, dids: &[String]) -> Result<Vec<i32>, sqlx::Error> {
        if dids.is_empty() {
            return Ok(Vec::new());
        }
        sqlx::query_scalar("SELECT id FROM dids WHERE did = ANY($1) ORDER BY id").bind(dids).fetch_all(self.pool()).await
    }

    /// The references `uris` name, as a reference filter matches them.
    async fn refs_of(&self, uris: &[String]) -> Result<Refs, sqlx::Error> {
        let mut refs = Refs::default();
        for uri in uris {
            if let Some((author, coll, rkey)) = self.whole_key(uri).await? {
                refs.authors.push(author);
                refs.colls.push(coll);
                refs.rkeys.push(rkey);
            } else if !matches!(crate::db::ids::uri_parts(uri), crate::db::ids::UriParts::Whole { .. }) {
                refs.raws.push(uri.clone());
            }
        }
        Ok(refs)
    }

    /// Turn the parameters into a plan, or the lexicon error they earn.
    async fn search_plan(&self, viewer: &Viewer, p: &PostSearchParams, now: DateTime<Utc>) -> Result<Result<Plan, ViewError>, sqlx::Error> {
        let cfg = &self.inner.cfg.search;
        let max = usize::try_from(cfg.max_filter_values).unwrap_or(usize::MAX);
        let ops = match operators(p.query.as_deref().unwrap_or_default()) {
            Ok(ops) => ops,
            Err(e) => return Ok(Err(e)),
        };
        // Each array parameter, with the operator values that join it.
        let sizes = [
            p.authors.len() + ops.from.len(),
            p.exclude_authors.len(),
            p.mentions.len() + ops.mentions.len(),
            p.exclude_mentions.len(),
            p.domains.len() + ops.domains.len(),
            p.exclude_domains.len(),
            p.urls.len(),
            p.exclude_urls.len(),
            p.embedded.len(),
            p.exclude_embedded.len(),
            p.hashtags.len() + ops.tags.len(),
            p.exclude_hashtags.len(),
            p.languages.len() + ops.langs.len(),
            p.exclude_languages.len(),
        ];
        if sizes.iter().any(|n| *n > max) {
            return Ok(Err(bad(format!("a filter takes at most {max} values"))));
        }
        let sort = match (p.sort.as_deref(), p.v2) {
            (None, _) | (Some("latest"), false) | (Some("recent"), true) => Sort::Latest,
            (Some("top"), _) => Sort::Top,
            (Some(other), _) => return Ok(Err(ViewError::new("InvalidRequest", format!("unknown sort {other:?}")))),
        };
        let mut since = ops.since;
        let mut until = ops.until;
        for (raw, bound, later) in [(&p.since, &mut since, true), (&p.until, &mut until, false)] {
            let Some(raw) = raw else { continue };
            let Some(at) = date(raw) else {
                return Ok(Err(bad(format!("{raw:?} is not a datetime or a date"))));
            };
            *bound = Some(bound.map_or(at, |b| if later { b.max(at) } else { b.min(at) }));
        }

        let mut filters: Vec<Filter> = Vec::new();
        if !ops.words.is_empty() {
            // Nothing but negations would match nearly every post.
            if ops.words.iter().all(|w| w.starts_with('-')) {
                return Ok(Err(bad("a query needs at least one term that is not negated")));
            }
            filters.push(Filter::Text(ops.words.join(" ")));
        }

        // Accounts. An include set that resolves to nobody matches nothing.
        macro_rules! resolved {
            ($list:expr) => {
                match self.local_dids($list).await? {
                    Ok(dids) => dids,
                    Err(e) => return Ok(Err(e)),
                }
            };
        }
        let some_or_nothing = |values: Vec<String>, some: &dyn Fn(Vec<String>) -> Filter| {
            if values.is_empty() { Filter::Nothing } else { some(values) }
        };
        if !p.authors.is_empty() {
            filters.push(some_or_nothing(resolved!(&p.authors), &Filter::Authors));
        }
        for one in &ops.from {
            filters.push(some_or_nothing(resolved!(std::slice::from_ref(one)), &Filter::Authors));
        }
        let excluded = resolved!(&p.exclude_authors);
        if !excluded.is_empty() {
            filters.push(Filter::NotAuthors(excluded));
        }
        // Mentions are stored by account id: a DID with none is mentioned by
        // no stored post.
        if !p.mentions.is_empty() {
            let ids = self.known_ids(&resolved!(&p.mentions)).await?;
            filters.push(if ids.is_empty() { Filter::Nothing } else { Filter::Mentions(Match::Any, ids) });
        }
        for one in &ops.mentions {
            let dids = resolved!(std::slice::from_ref(one));
            let ids = self.known_ids(&dids).await?;
            filters.push(if ids.is_empty() || ids.len() < dids.len() { Filter::Nothing } else { Filter::Mentions(Match::All, ids) });
        }
        let excluded = self.known_ids(&resolved!(&p.exclude_mentions)).await?;
        if !excluded.is_empty() {
            filters.push(Filter::Mentions(Match::None, excluded));
        }

        // Links, tags and languages, each normalized as it is stored. A
        // value that cannot be stored (an at-uri as a `url`, say) cannot
        // match.
        let normalized = |values: &[String], f: &dyn Fn(&str) -> Option<String>| -> Vec<String> {
            let mut out: Vec<String> = values.iter().filter_map(|v| f(v)).collect();
            out.sort();
            out.dedup();
            out
        };
        let lang = |v: &str| Some(v.trim().to_lowercase()).filter(|l| !l.is_empty());
        // V1's `tag[]` is "all of"; V2's `hashtags[]` is "any of".
        let tags = if p.v2 { Match::Any } else { Match::All };
        let arrays: [ArrayFilter<'_>; 4] = [
            ("link_domains", &p.domains, &ops.domains, &p.exclude_domains, Match::Any, &normalize_domain),
            ("link_urls", &p.urls, &[], &p.exclude_urls, Match::Any, &normalize_url),
            ("tags", &p.hashtags, &ops.tags, &p.exclude_hashtags, tags, &normalize_tag),
            ("lang_prefixes", &p.languages, &ops.langs, &p.exclude_languages, Match::Any, &lang),
        ];
        for (column, include, inline, exclude, mode, normalize) in arrays {
            if !include.is_empty() {
                let values = normalized(include, normalize);
                // "All of" with a value that cannot match is nothing too.
                let short = mode == Match::All && values.len() < include.len();
                filters.push(if values.is_empty() || short { Filter::Nothing } else { Filter::Array(column, mode, values) });
            }
            for one in inline {
                filters.push(Filter::Array(column, Match::All, vec![one.clone()]));
            }
            let values = normalized(exclude, normalize);
            if !values.is_empty() {
                filters.push(Filter::Array(column, Match::None, values));
            }
        }
        // A host ban's `*.` link patterns: their posts are left out (their
        // parent-domain expansion matches every subdomain); bare patterns
        // are left to the gate, which drops them from the page.
        let (banned_domains, _) = crate::host_bans::links::patterns(crate::host_bans::HostBans::global());
        if !banned_domains.is_empty() {
            filters.push(Filter::Array("link_domains", Match::None, banned_domains));
        }

        // Record embeds and thread position. A private-tier value never
        // reaches a comparison.
        if !p.embedded.is_empty() {
            let public: Vec<String> = p.embedded.iter().filter(|u| !is_private_uri(u)).cloned().collect();
            filters.push(if public.is_empty() { Filter::Nothing } else { Filter::Quotes(self.refs_of(&public).await?) });
        }
        let excluded: Vec<String> = p.exclude_embedded.iter().filter(|u| !is_private_uri(u)).cloned().collect();
        if !excluded.is_empty() {
            filters.push(Filter::NotQuotes(self.refs_of(&excluded).await?));
        }
        if let Some(uri) = &p.reply_parent {
            filters.push(if is_private_uri(uri) { Filter::Nothing } else { Filter::ReplyParent(self.refs_of(std::slice::from_ref(uri)).await?) });
        }
        if let Some(uri) = &p.thread_root {
            filters.push(if is_private_uri(uri) { Filter::Nothing } else { Filter::ThreadRoot(self.refs_of(std::slice::from_ref(uri)).await?) });
        }
        if p.has_media {
            filters.push(Filter::HasMedia);
        }
        if p.has_video {
            filters.push(Filter::HasVideo);
        }
        match (p.replies_only, p.exclude_replies) {
            (true, true) => return Ok(Err(bad("repliesOnly and excludeReplies cannot both be set"))),
            (true, false) => filters.push(Filter::RepliesOnly),
            (false, true) => filters.push(Filter::NoReplies),
            (false, false) => {}
        }
        if p.following {
            if viewer.state_did().is_none() {
                return Ok(Err(ViewError::new("InvalidRequest", "following needs a signed-in member")));
            }
            filters.push(Filter::Following);
        }
        if filters.is_empty() {
            return Ok(Err(bad("a search needs a query or a filter")));
        }

        // The time window (design-v3 §9.0): an explicit `since` is the
        // lower bound; else V2's `allTime` has none; else it is the window
        // before `until`, or before now.
        if since.is_none() && !(p.v2 && p.all_time) {
            let days = if !p.v2 && sort == Sort::Top { cfg.top_window_days } else { cfg.recent_window_days };
            let end = until.map_or(now, |u| u.min(now));
            since = Some(end - TimeDelta::days(i64::from(days)));
        }
        Ok(Ok(Plan { filters, sort, since, until }))
    }

    /// `app.bsky.feed.searchPosts` and `searchPostsV2`.
    ///
    /// # Errors
    ///
    /// Database errors other than the search's own timeout, which is the
    /// lexicon's `BadQueryString`.
    pub async fn search_posts(&self, viewer: &Viewer, req: &Requester, p: &PostSearchParams) -> ViewResult<Value> {
        let endpoint = if p.v2 { "searchPostsV2" } else { "searchPosts" };
        match self.find_posts(viewer, p, None, endpoint).await? {
            Ok(found) => Ok(Ok(self.found_posts(viewer, req, &found).await?)),
            Err(e) => Ok(Err(e)),
        }
    }

    /// A page of matches for `p`, before anything is hydrated: by the
    /// authors in S, or by those of `only`.
    ///
    /// # Errors
    ///
    /// As [`Hydrator::search_posts`].
    pub async fn find_posts(&self, viewer: &Viewer, p: &PostSearchParams, only: Option<&[String]>, endpoint: &'static str) -> Result<Result<FoundPosts, ViewError>, HydrationError> {
        let cfg = self.inner.cfg.search.clone();
        let plan = match self.search_plan(viewer, p, Utc::now()).await? {
            Ok(plan) => plan,
            Err(e) => return Ok(Err(e)),
        };
        let me = viewer.state_did();
        let anonymous = viewer.did.is_none();
        let relays = self.hidden_relays().await;
        let limit = i64::from(p.limit.clamp(1, 100));
        let max_offset = i64::from(cfg.max_offset.min(cfg.top_candidates));

        let mut qb: QueryBuilder<'_, Postgres> = QueryBuilder::new("");
        let mut offset = 0;
        match plan.sort {
            Sort::Latest => {
                qb.push("SELECT at_uri(n.author, 1::smallint, n.rkey), n.created_at");
                plan.push_from(&mut qb, me, anonymous, &relays, only);
                if let (Some(at), Some(uri)) = parse_local_cursor(p.cursor.as_deref()) {
                    // A cursor URI that names no key sorts below every row of
                    // its time.
                    let key = self.whole_key(&uri).await?.filter(|k| k.1 == crate::db::ids::COLL_POST);
                    let (author, rkey) = key.map_or((i32::MIN, i64::MIN), |k| (k.0, k.2));
                    qb.push(" AND (n.created_at, n.author, n.rkey) < (").push_bind(at).push(", ").push_bind(author).push(", ").push_bind(rkey).push(")");
                }
                qb.push(" ORDER BY n.created_at DESC, n.author DESC, n.rkey DESC LIMIT ").push_bind(limit);
            }
            // "Top among the most recent matches": only the newest
            // candidates are scored, from stored counts. No call is made.
            Sort::Top => {
                crate::counts::before_read(self.pool()).await;
                offset = p.cursor.as_deref().and_then(|c| c.parse::<i64>().ok()).unwrap_or(0).max(0);
                if offset > max_offset {
                    return Ok(Ok(FoundPosts::default()));
                }
                qb.push("WITH c AS (SELECT n.author, n.rkey, at_uri(n.author, 1::smallint, n.rkey) AS uri, n.created_at, n.search_tsv");
                plan.push_from(&mut qb, me, anonymous, &relays, only);
                qb.push(" ORDER BY n.created_at DESC, n.author DESC, n.rkey DESC LIMIT ").push_bind(i64::from(cfg.top_candidates));
                qb.push(
                    ") SELECT c.uri, c.created_at FROM c \
                     LEFT JOIN post_counts pc ON pc.author = c.author AND pc.rkey = c.rkey \
                     LEFT JOIN constellation_counts cc ON cc.target = c.uri",
                );
                // A stored Constellation count is used only while §II-9.6
                // would still use it, and not once full indexing holds every
                // count of a post (the interaction rule).
                let ix = self.interactions().await;
                let post_counts_local = [crate::config::FullGroup::Likes, crate::config::FullGroup::Reposts, crate::config::FullGroup::Posts].iter().all(|g| ix.counts(*g));
                if self.inner.cfg.counts.public_source == CountsSource::Local || post_counts_local {
                    qb.push(" AND false");
                } else {
                    let stale = i32::try_from(self.inner.cfg.counts.stale_max_secs).unwrap_or(i32::MAX);
                    qb.push(" AND cc.fetched_at >= now() - make_interval(secs => ").push_bind(stale).push(")");
                }
                qb.push(
                    " ORDER BY (1 + CASE WHEN cc.target IS NOT NULL \
                         THEN COALESCE(cc.likes, 0) + COALESCE(cc.reposts, 0) + COALESCE(cc.replies, 0) + COALESCE(cc.quotes, 0) \
                         ELSE COALESCE(pc.like_count + pc.repost_count + pc.reply_count + pc.quote_count, 0) END) * ",
                );
                match plan.text() {
                    Some(text) => {
                        qb.push("COALESCE(ts_rank_cd(c.search_tsv, websearch_to_tsquery('simple', ").push_bind(text.to_string()).push(")), 1)");
                    }
                    None => {
                        qb.push("1");
                    }
                }
                qb.push(" DESC, c.created_at DESC, c.author DESC, c.rkey DESC LIMIT ").push_bind(limit).push(" OFFSET ").push_bind(offset);
            }
        }

        let mut tx = self.pool().begin().await?;
        set_timeout(&mut tx, cfg.statement_timeout_ms).await?;
        let started = std::time::Instant::now();
        let found = qb.build_query_as().fetch_all(&mut *tx).await;
        metrics::histogram!(METRIC_DURATION, "endpoint" => endpoint).record(started.elapsed().as_secs_f64());
        let rows: Vec<(String, DateTime<Utc>)> = match found {
            Ok(rows) => rows,
            Err(error) if timed_out(&error) => {
                metrics::counter!(METRIC_TIMEOUT, "endpoint" => endpoint).increment(1);
                return Ok(Err(bad("query too expensive")));
            }
            Err(error) => return Err(error.into()),
        };
        // `hitsTotal`: exact, and only when small. It runs after the page
        // under a savepoint, so its timeout costs the count and nothing
        // else.
        let cap = i64::from(cfg.hits_total_max);
        let hits: Option<i64> = {
            let mut count: QueryBuilder<'_, Postgres> = QueryBuilder::new("SELECT count(*) FROM (SELECT 1");
            plan.push_from(&mut count, me, anonymous, &relays, only);
            count.push(" LIMIT ").push_bind(cap + 1).push(") s");
            let mut savepoint = tx.begin().await?;
            set_timeout(&mut savepoint, cfg.hits_total_timeout_ms).await?;
            match count.build_query_scalar::<i64>().fetch_one(&mut *savepoint).await {
                Ok(n) => {
                    savepoint.commit().await?;
                    Some(n).filter(|n| *n <= cap)
                }
                Err(error) if timed_out(&error) => {
                    savepoint.rollback().await?;
                    None
                }
                Err(error) => return Err(error.into()),
            }
        };
        tx.commit().await?;

        let full = i64::try_from(rows.len()).unwrap_or(0) == limit;
        let cursor = match plan.sort {
            Sort::Latest => rows.last().filter(|_| full).map(|(uri, at)| local_cursor(*at, uri)),
            Sort::Top => (full && offset + limit <= max_offset).then(|| (offset + limit).to_string()),
        };
        Ok(Ok(FoundPosts { uris: rows.into_iter().map(|(uri, _)| uri).collect(), cursor, hits }))
    }

    /// The body of a page [`Hydrator::find_posts`] found.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn found_posts(&self, viewer: &Viewer, req: &Requester, found: &FoundPosts) -> Result<PublicEmit<Value>, HydrationError> {
        let uris = &found.uris;
        // Hydrate, then filter: the moderation gate, and the viewer's
        // blocks and mutes with what only a lookup knows (an inbound list
        // block).
        let ctx = self.post_context(viewer, req, uris, CountMode::List).await?;
        let state = &ctx.profiles.viewer;
        let posts: Vec<Value> = uris
            .iter()
            .filter(|uri| ctx.gates.get(*uri).copied().unwrap_or(Gate::Visible).listable())
            .filter(|uri| {
                let author = uri_author(uri).unwrap_or_default();
                !state.blocked_either_way(author) && !state.muted.contains(author)
            })
            .filter_map(|uri| ctx.post_view(uri))
            .collect();
        let mut out = json!({ "posts": posts });
        if let Some(cursor) = &found.cursor {
            out["cursor"] = json!(cursor);
        }
        if let Some(hits) = found.hits {
            out["hitsTotal"] = json!(hits);
        }
        Ok(Self::emit(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregations::ScopeSets;
    use crate::hydration::testing::{actor, exec, hydrator, post};
    use crate::test_support::fresh_db;

    const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const CAROL: &str = "did:plc:cccccccccccccccccccccccc";
    const OUTSIDE: &str = "did:plc:oooooooooooooooooooooooo";

    #[test]
    fn operators_leave_the_text_and_bad_values_are_refused() {
        let ops = operators("rust \"from: me\" from:alice.example.com #Rust lang:EN domain:WWW.Example.com since:2026-01-02 note:x").expect("ok");
        assert_eq!(ops.words, ["rust", "\"from: me\"", "note:x"]);
        assert_eq!((ops.from, ops.tags, ops.langs, ops.domains), (vec!["alice.example.com".to_string()], vec!["rust".to_string()], vec!["en".to_string()], vec!["example.com".to_string()]));
        assert_eq!(ops.since, date("2026-01-02T00:00:00Z"));
        for malformed in ["from:not_a_handle", "since:yesterday", "lang:", "until:2026-13-01"] {
            assert_eq!(operators(malformed).expect_err(malformed).error, BAD_QUERY);
        }
        // A datetime without a zone is UTC; a date alone is midnight UTC.
        assert_eq!(date("2026-03-04T05:06:07"), date("2026-03-04T05:06:07Z"));
        assert!(date("03/04/2026").is_none());
    }

    fn params(query: &str) -> PostSearchParams {
        PostSearchParams { query: Some(query.to_string()), limit: 25, ..PostSearchParams::default() }
    }

    fn uris(view: &Value) -> Vec<String> {
        view["posts"].as_array().expect("posts").iter().map(|p| p["uri"].as_str().expect("uri").rsplit('/').next().expect("rkey").to_string()).collect()
    }

    /// B-38 / B-39 (design-v3 §9.0 – §9.2): text, operators, filters, the
    /// corpus, the viewer's exclusions, the window, and both sorts.
    #[tokio::test]
    async fn posts_are_found_by_text_and_filters_within_scope() {
        let Some(db) = fresh_db("search_posts").await else {
            return;
        };
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let p = &db.pool;
        for (did, handle) in [(ALICE, "alice.example.com"), (BOB, "bob.example.com"), (CAROL, "carol.example.com"), (OUTSIDE, "out.example.com")] {
            actor(p, did, handle, handle).await;
        }
        for did in [ALICE, BOB, CAROL] {
            sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 2)").bind(did).execute(p).await.expect("scope");
        }
        exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{ALICE}', 'admin', now())")).await;
        let a = post(p, ALICE, "3ka", "rust is a fine language", None, None).await;
        let bob_post = post(p, BOB, "3kb", "rust and tokio", None, None).await;
        let c = post(p, BOB, "3kc", "a reply about rust", Some(&bob_post), Some(&bob_post)).await;
        let d = post(p, CAROL, "3kd", "rust from carol", None, None).await;
        post(p, OUTSIDE, "3ke", "rust from outside the scope", None, None).await;
        let f = post(p, BOB, "3kf", "an old post about rust", None, None).await;
        use crate::test_support::posts::{key_is, set_created_at};
        exec(p, "UPDATE post_search SET tags = '{}', link_domains = '{}', link_urls = '{}', lang_prefixes = '{en}'").await;
        exec(p, &format!("UPDATE post_search SET tags = '{{tokio}}', link_domains = '{{example.org,docs.example.org}}', lang_prefixes = '{{pt,pt-br}}' WHERE {}", key_is("", &bob_post))).await;
        set_created_at(p, &f, "now() - interval '90 days'").await;
        set_created_at(p, &a, "now() - interval '1 hour'").await;
        set_created_at(p, &bob_post, "now() - interval '2 hours'").await;
        set_created_at(p, &c, "now() - interval '3 hours'").await;
        set_created_at(p, &d, "now() - interval '4 hours'").await;
        crate::test_support::interactions::set_post_counts(p, &format!("at://{CAROL}/app.bsky.feed.post/3kd"), (50, 0, 0, 0)).await;

        let mut sets = ScopeSets::default();
        for did in [ALICE, BOB, CAROL] {
            sets.scope.insert(did.to_string());
        }
        sets.members.insert(ALICE.to_string());
        let h = hydrator(p, sets);
        let req = Requester::test();
        let anon = Viewer::anonymous();
        let search = |viewer: Viewer, params: PostSearchParams| {
            let h = h.clone();
            let req = req.clone();
            async move { h.search_posts(&viewer, &req, &params).await.expect("db").map(|v| v.inner().clone()) }
        };

        // Newest first, in scope only, inside the recent window.
        let found = search(anon.clone(), params("rust")).await.expect("view");
        assert_eq!(uris(&found), ["3ka", "3kb", "3kc", "3kd"]);
        assert_eq!(found["hitsTotal"], json!(4));
        // The whole corpus, with V2's allTime.
        let all = search(anon.clone(), PostSearchParams { v2: true, all_time: true, ..params("rust") }).await.expect("view");
        assert_eq!(uris(&all).len(), 5);
        // Keyset pages.
        let first = search(anon.clone(), PostSearchParams { limit: 2, ..params("rust") }).await.expect("view");
        let next = search(anon.clone(), PostSearchParams { limit: 2, cursor: first["cursor"].as_str().map(str::to_string), ..params("rust") }).await.expect("view");
        assert_eq!((uris(&first), uris(&next)), (vec!["3ka".to_string(), "3kb".to_string()], vec!["3kc".to_string(), "3kd".to_string()]));

        // Operators and filters join with AND; handles resolve locally.
        assert_eq!(uris(&search(anon.clone(), params("rust from:bob.example.com")).await.expect("view")), ["3kb", "3kc"]);
        assert_eq!(uris(&search(anon.clone(), params("from:nobody.example.com rust")).await.expect("view")), Vec::<String>::new());
        assert_eq!(uris(&search(anon.clone(), params("#tokio")).await.expect("view")), ["3kb"]);
        assert_eq!(uris(&search(anon.clone(), params("rust domain:example.org lang:pt")).await.expect("view")), ["3kb"]);
        assert_eq!(uris(&search(anon.clone(), params("rust -tokio")).await.expect("view")), ["3ka", "3kc", "3kd"]);
        let v2 = |f: &dyn Fn(&mut PostSearchParams)| {
            let mut p = PostSearchParams { v2: true, ..params("rust") };
            f(&mut p);
            p
        };
        assert_eq!(uris(&search(anon.clone(), v2(&|p| p.exclude_replies = true)).await.expect("view")), ["3ka", "3kb", "3kd"]);
        assert_eq!(uris(&search(anon.clone(), v2(&|p| p.thread_root = Some(bob_post.clone()))).await.expect("view")), ["3kb", "3kc"]);
        assert_eq!(uris(&search(anon.clone(), v2(&|p| p.exclude_hashtags = vec!["Tokio".into()])).await.expect("view")), ["3ka", "3kc", "3kd"]);
        assert_eq!(uris(&search(anon.clone(), v2(&|p| p.exclude_authors = vec![BOB.into(), "carol.example.com".into()])).await.expect("view")), ["3ka"]);
        // A private-tier value matches nothing and is never compared.
        let private = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.post/3kz".to_string();
        assert_eq!(uris(&search(anon.clone(), v2(&|p| p.reply_parent = Some(private.clone()))).await.expect("view")), Vec::<String>::new());
        assert_eq!(uris(&search(anon.clone(), v2(&|p| p.exclude_embedded = vec![private.clone()])).await.expect("view")).len(), 4);

        // Top: the newest candidates, by stored engagement.
        let top = search(anon.clone(), PostSearchParams { sort: Some("top".into()), ..params("rust") }).await.expect("view");
        assert_eq!(uris(&top)[0], "3kd");

        // What is refused, and with which error.
        for (params, error) in [
            (params("-rust"), BAD_QUERY),
            (params(""), BAD_QUERY),
            (v2(&|p| (p.replies_only, p.exclude_replies) = (true, true)), BAD_QUERY),
            (v2(&|p| p.hashtags = (0..26).map(|i| format!("t{i}")).collect()), BAD_QUERY),
            (v2(&|p| p.following = true), "InvalidRequest"),
            (PostSearchParams { since: Some("soon".into()), ..params("rust") }, BAD_QUERY),
        ] {
            assert_eq!(search(anon.clone(), params).await.expect_err("refused").error, error);
        }

        // A ready member: a mute and a block drop their authors, and
        // `following` keeps the accounts the member follows.
        let alice = Viewer { did: Some(ALICE.to_string()), hydrate: true };
        exec(p, &format!("INSERT INTO mutes (viewer_did, subject_did) VALUES ('{ALICE}', '{CAROL}')")).await;
        let found = search(alice.clone(), params("rust")).await.expect("view");
        assert_eq!((uris(&found), &found["hitsTotal"]), (vec!["3ka".to_string(), "3kb".to_string(), "3kc".to_string()], &json!(3)));
        crate::test_support::graph::follow(p, ALICE, BOB, "1").await;
        assert_eq!(uris(&search(alice.clone(), v2(&|p| p.following = true)).await.expect("view")), ["3kb", "3kc"]);

        // Signed out, an author who asks not to be shown is left out.
        crate::test_support::actors::set_record(p, BOB, &json!({"labels": {"values": [{"val": "!no-unauthenticated"}]}})).await;
        assert_eq!(uris(&search(anon.clone(), params("rust")).await.expect("view")), ["3ka", "3kd"]);
        assert_eq!(uris(&search(alice, params("tokio")).await.expect("view")), ["3kb"]);
        // `search_duration_seconds{endpoint}`: every query that ran is timed.
        let text = handle.render();
        let timed = crate::test_support::series(&text, "search_duration_seconds_count", &["endpoint=\"searchPosts\""]);
        assert!(timed.is_some_and(|n| n >= 4.0), "{text}");
        db.drop_db().await;
    }
}
