//! Stats (`/admin/stats`): how much is indexed, and the endpoints in use
//! since Prism started, with one line each on the space used, the private
//! posts stored and account lookups, which Storage, Private posts and
//! Account lookups show in full. Nothing here changes anything, and nothing counts a large
//! table: big tables are Postgres's own estimates from the storage sampler,
//! marked "about".

use std::net::SocketAddr;

use askama::Template;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;

use super::health::{Figure, FigureGroup, database_words};
use super::{Nav, ago, bytes, css, render, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::health::{Snapshot, count, timed_count};
use crate::admin::stats::{self, PUBLIC_TABLES, HEADLINE};
use crate::admin::usage::{self, Class};
use crate::firehose::feed::{Kind, Outcome, Source, Totals};

const UNKNOWN: &str = "unknown";

fn fig(label: &str, value: impl Into<String>) -> Figure {
    Figure { label: label.to_string(), value: value.into(), link: None }
}

/// A table's size.
pub struct TableRow {
    pub label: String,
    pub table: String,
    pub rows: String,
    pub size: String,
}

/// A method and its use.
pub struct EndpointRow {
    pub name: String,
    pub nsid: String,
    pub total: String,
    pub counts: Vec<String>,
    pub last: String,
}

/// A method never used since the start.
pub struct NeverRow {
    pub name: String,
    pub nsid: String,
}

#[derive(Template)]
#[template(path = "stats.html")]
struct StatsPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// The database against its budget, in words.
    database: String,
    /// The private posts stored, in words.
    private_stored: String,
    /// Lodestar, in words.
    lodestar: String,
    groups: Vec<FigureGroup>,
    /// When the sampler last measured the tables.
    as_of: String,
    tables: Vec<TableRow>,
    /// When endpoint counting began.
    counting_since: String,
    used: Vec<EndpointRow>,
    never: Vec<NeverRow>,
}

fn about(v: Option<f64>) -> String {
    v.map_or_else(|| UNKNOWN.to_string(), |n| format!("about {}", count(n)))
}

fn exact(v: Option<i64>) -> String {
    #[allow(clippy::cast_precision_loss)]
    v.map_or_else(|| UNKNOWN.to_string(), |n| count(n as f64))
}

/// The rows of `table` the sampler last reported.
fn rows_of(s: &Snapshot, table: &str) -> Option<f64> {
    s.sum_where(crate::db::sampler::METRIC_TABLE_ROWS, "table", table)
}

/// Kept and refused blocks since the start, from the live feed's totals:
/// every block kind, every source.
fn blocks_since_start(t: &Totals) -> (u64, u64) {
    let kinds = [Kind::Block, Kind::ListBlock];
    let sum = |outcomes: &[Outcome]| -> u64 {
        Source::ALL.iter().flat_map(|s| kinds.iter().flat_map(move |k| outcomes.iter().map(move |o| t.get(*s, *k, *o)))).sum()
    };
    (sum(&[Outcome::Written, Outcome::ReferenceOnly]), sum(&[Outcome::NoMemberSide]))
}

/// The Blocks group's first label and its note: in full network indexing
/// with every account's blocks stored, every block is kept; otherwise only
/// those with a member on one side.
#[must_use]
pub fn blocks_words(every_block: bool) -> (&'static str, &'static str) {
    if every_block {
        (
            "Kept since Prism started",
            "Prism is indexing the full network and keeps every account's blocks and blocks of whole lists. Blocks with no member involved were not kept while it indexed less.",
        )
    } else {
        ("Kept since Prism started (a member is involved)", "Prism keeps only blocks made by or against a member.")
    }
}

/// The scope by its first hold, as of the last nightly clean-up.
fn holds(s: &Snapshot) -> Vec<Figure> {
    const HOLDS: [(&str, &str); 5] = [
        ("member", "Members themselves"),
        ("follow", "Followed by a member"),
        ("interaction", "A member replied, quoted, liked or reposted lately"),
        ("subscription", "On a list a member subscribes to"),
        ("none", "Kept for now (waiting period or the clean-up limit)"),
    ];
    HOLDS
        .iter()
        .map(|(hold, label)| {
            let v = s.sum_where(crate::aggregations::rebuild::METRIC_SCOPE_BY_HOLD, "hold", hold);
            fig(label, v.map_or_else(|| "not measured yet".to_string(), count))
        })
        .collect()
}

fn endpoint_rows(rows: Vec<usage::Row>) -> (Vec<EndpointRow>, Vec<NeverRow>) {
    let (mut used, never): (Vec<usage::Row>, Vec<usage::Row>) = rows.into_iter().partition(|r| r.total > 0);
    used.sort_by(|a, b| b.total.cmp(&a.total).then_with(|| a.nsid.cmp(&b.nsid)));
    #[allow(clippy::cast_precision_loss)]
    let n = |v: u64| count(v as f64);
    let used = used
        .into_iter()
        .map(|r| EndpointRow {
            name: usage::plain_name(&r.nsid),
            total: n(r.total),
            counts: Class::ALL.iter().map(|c| n(r.by_class[*c as usize])).collect(),
            last: r.last.map_or_else(|| "—".to_string(), ago),
            nsid: r.nsid,
        })
        .collect();
    let never = never.into_iter().filter(|r| r.registered).map(|r| NeverRow { name: usage::plain_name(&r.nsid), nsid: r.nsid }).collect();
    (used, never)
}

/// `GET /admin/stats`.
#[allow(clippy::too_many_lines)]
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let s = state.health.metrics.as_ref().map_or_else(|| stats::series(""), |m| stats::series(&m.render()));
    let (members, ready, denied, sizes) = tokio::join!(
        timed_count(&state.pool, "SELECT count(*) FROM members"),
        timed_count(&state.pool, "SELECT count(*) FROM members WHERE ready_at IS NOT NULL"),
        timed_count(&state.pool, "SELECT count(*) FROM member_denials"),
        stats::scope_sizes(&state.scope),
    );
    let mut groups = vec![FigureGroup {
        title: "People",
        figures: vec![
            fig("Members", exact(members)),
            fig("Members ready (first sync done)", exact(ready)),
            fig("Denied accounts", exact(denied)),
            fig("Accounts with kryphocron posts", count_usize(sizes.owners)),
            fig("Accounts kept fully in sync (members and kryphocron posters)", count_usize(sizes.tracked)),
        ],
        note: "Exact counts.".to_string(),
    }];
    // Joins by how they came: auto-join, an invite, an operator.
    let mut joins = Vec::new();
    for (source, words) in [("auto_enroll", "by auto-join"), ("invite", "with an invite"), ("admin", "added by an operator")] {
        for (span, label) in [("1 day", "last day"), ("7 days", "last week")] {
            let n = timed_count(&state.pool, &format!("SELECT count(*) FROM members WHERE source = '{source}' AND added_at > now() - interval '{span}'")).await;
            joins.push(fig(&format!("Joined {words}, {label}"), exact(n)));
        }
    }
    groups.push(FigureGroup { title: "Joins", figures: joins, note: "Members who joined lately and are still members, by how they came.".to_string() });

    let mut scope = vec![fig("Accounts Prism follows", count_usize(sizes.scope))];
    scope.extend(holds(&s));
    groups.push(FigureGroup {
        title: "Accounts Prism follows",
        figures: scope,
        note: "The members and the accounts around them. Each is counted under its first reason; the reasons are measured at the nightly clean-up.".to_string(),
    });

    groups.push(FigureGroup {
        title: "Records",
        figures: PUBLIC_TABLES[..HEADLINE].iter().chain(PUBLIC_TABLES.iter().filter(|(t, _)| *t == "actors")).map(|(t, l)| fig(l, about(rows_of(&s, t)))).collect(),
        note: String::new(),
    });

    let (kept, refused) = blocks_since_start(&state.live.tap().totals());
    let every_block = {
        let sets = state.scope.read_guard().await;
        sets.public.breadth == crate::indexing::Breadth::Full && sets.full.blocks_local
    };
    let (kept_label, note) = blocks_words(every_block);
    #[allow(clippy::cast_precision_loss)]
    let blocks = vec![
        fig(kept_label, count(kept as f64)),
        fig("Not kept since Prism started (no member involved)", count(refused as f64)),
        fig("Blocks stored", about(rows_of(&s, "blocks"))),
        fig("Blocks of whole lists stored", about(rows_of(&s, "list_blocks"))),
    ];
    groups.push(FigureGroup { title: "Blocks", figures: blocks, note: note.to_string() });

    #[allow(clippy::cast_precision_loss)]
    let tables = stats::tables(&s)
        .into_iter()
        .map(|t| TableRow {
            rows: format!("about {}", count(t.rows)),
            size: t.bytes.map_or_else(|| UNKNOWN.to_string(), bytes),
            label: t.label,
            table: t.table,
        })
        .collect();
    let as_of = stats::sampled_at().map_or_else(|| "not measured yet since Prism started (every 5 minutes)".to_string(), |t| format!("{} ({})", when(t), ago(t)));

    let started = state.usage.started();
    let (used, never) = endpoint_rows(state.usage.rows());
    render(
        StatusCode::OK,
        &StatsPage {
            css: css(),
            nav: Some(Nav::page(&op, crate::admin::menu::PageId::Stats)),
            title: "Stats".to_string(),
            database: database_words(&state, Some(&s)),
            private_stored: super::private::stored_words(&s),
            lodestar: super::network::summary(&state, &s),
            groups,
            as_of,
            tables,
            counting_since: format!("{} ({})", when(started), ago(started)),
            used,
            never,
        },
    )
}

#[allow(clippy::cast_precision_loss)]
fn count_usize(n: usize) -> String {
    count(n as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_rows_split_used_and_never() {
        let row = |nsid: &str, total: u64, registered: bool| usage::Row {
            nsid: nsid.to_string(),
            by_class: [total, 0, 0, 0, 0],
            total,
            last: (total > 0).then(chrono::Utc::now),
            registered,
        };
        let (used, never) = endpoint_rows(vec![row("a.b.getOne", 3, true), row("a.b.getTwo", 0, true), row("a.b.getMany", 9, false), row("a.b.gone", 0, false)]);
        assert_eq!(used.iter().map(|r| r.nsid.as_str()).collect::<Vec<_>>(), ["a.b.getMany", "a.b.getOne"]);
        assert_eq!(used[1].counts[0], "3");
        assert_eq!(used[1].last, "just now");
        assert_eq!(never.iter().map(|r| r.nsid.as_str()).collect::<Vec<_>>(), ["a.b.getTwo"]);
    }
}
