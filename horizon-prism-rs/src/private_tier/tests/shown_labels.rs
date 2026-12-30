//! Kryphocron moderation services' labels on a kryphocron post's own view:
//! shown to a reader of the post on every private path, in its exact
//! shape, with nothing of another version; never to anyone else, never in
//! a header or a public answer; the enforcement values never shown.

use super::*;
use crate::moderation::sources;
use crate::moderation::subscriber::Role;
use crate::test_support::hooks;

const K: &str = "did:web:kryphocron-labeler.example";
const P: &str = "did:plc:pppppppppppppppppppppppp";
const NOW: &str = "now()";
const NEVER: &str = "NULL";

/// `K` bound as a kryphocron service and `P` as a public one.
async fn bind(pool: &PgPool) {
    sources::sync(pool, &[(K.to_string(), Role::Kryphocron), (P.to_string(), Role::Public)]).await.expect("bind");
}

/// A verified row from `src` on `uri` at `cid` (`""`: none); `cts` and
/// `exp` are SQL expressions.
#[allow(clippy::too_many_arguments)]
async fn label(pool: &PgPool, src: &str, uri: &str, cid: &str, val: &str, neg: bool, cts: &str, exp: &str) {
    sqlx::query(&format!(
        "INSERT INTO external_labels (src, uri, cid, val, neg, cts, exp, verified, seq) VALUES ($1, $2, $3, $4, $5, {cts}, {exp}, true, 1) \
         ON CONFLICT (src, uri, cid, val) DO UPDATE SET neg = EXCLUDED.neg, cts = EXCLUDED.cts, exp = EXCLUDED.exp, verified = true"
    ))
    .bind(src)
    .bind(uri)
    .bind(cid)
    .bind(val)
    .bind(neg)
    .execute(pool)
    .await
    .expect("label");
}

/// A post written through the writer at `rev` with the CID `cid`.
async fn put(f: &Fixture, rkey: &str, rev: &str, cid: &str, record: Value) {
    let report = f
        .writer
        .apply(
            ALICE,
            rev,
            &[RawOp { action: Action::Create, collection: NSID_POST_PRIVATE.into(), rkey: rkey.into(), cid: Some(cid.into()), record: Some(record) }],
            ApplyOptions { advance_applied_rev: false, dead_letter_readiness: false, attempts: 1, live: false, subscription_rules: false, source: WriteSource::Firehose },
        )
        .await
        .expect("apply");
    assert!(report.failed.is_empty(), "{report:?}");
}

/// The label `K` is shown for `val` on a view whose `indexedAt` is `at`.
fn shown(uri: &str, val: &str, at: &Value) -> Value {
    json!({"src": K, "uri": uri, "val": val, "cts": at})
}

/// The view's labels from `K`.
fn from_k(view: &Value) -> Vec<Value> {
    view["labels"].as_array().into_iter().flatten().filter(|l| l["src"] == K).cloned().collect()
}

/// Every post view under `v` (an object with `uri`, `cid` and `author`).
fn views<'a>(v: &'a Value, out: &mut Vec<&'a Value>) {
    match v {
        Value::Object(o) => {
            if o.get("uri").is_some_and(Value::is_string) && o.contains_key("cid") && o.get("author").is_some_and(Value::is_object) {
                out.push(v);
            }
            for child in o.values() {
                views(child, out);
            }
        }
        Value::Array(a) => {
            for child in a {
                views(child, out);
            }
        }
        _ => {}
    }
}

/// A body without its top-level `cursor`, whose sealing differs per answer.
fn uncursored(body: &str) -> String {
    match serde_json::from_str::<Value>(body) {
        Ok(Value::Object(mut o)) => {
            o.remove("cursor");
            Value::Object(o).to_string()
        }
        _ => body.to_string(),
    }
}

/// A reader and the author see `K`'s labels after the self-labels and
/// the operator's, in value order, each exactly `{src, uri, val, cts}` with
/// `cts` the view's `indexedAt`; a temporary one goes once it has run out.
#[tokio::test]
async fn a_reader_and_the_author_see_them() {
    let test = "shown-labels-reader";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    bind(&f.pool).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let self_labels = json!({"$type": format!("{KLEX}#selfLabels"), "values": [{"val": "nudity"}]});
    let t = f.post_with(ALICE, "3kshown11111", &aud, json!({"labels": self_labels})).await;
    exec(&f.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{t}', 'spam')")).await;
    label(&f.pool, K, &t, "", "porn", false, NOW, NEVER).await;
    label(&f.pool, K, &t, "bafy3kshown11111", "!warn", false, NOW, "now() + interval '1 hour'").await;
    f.ready_all().await;
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    for reader in [BOB, ALICE] {
        let (body, p) = one_post(&base, reader, &t).await;
        let labels = p["labels"].as_array().expect("labels");
        assert_eq!(labels.len(), 4, "{body}");
        assert_eq!((labels[0]["src"].as_str(), labels[0]["val"].as_str()), (Some(ALICE), Some("nudity")), "{body}");
        assert_eq!(labels[1]["val"], "spam", "{body}");
        assert!(labels[1]["src"] != ALICE && labels[1]["src"] != K, "{body}");
        assert_eq!(labels[2..], [shown(&t, "!warn", &p["indexedAt"]), shown(&t, "porn", &p["indexedAt"])], "{body}");
        assert!(!body.contains("\"exp\""), "{body}");
    }
    // Given since the version was stored, its end passed.
    exec(&f.pool, &format!("UPDATE private_posts SET cid_at = now() - interval '3 hours' WHERE uri = '{t}'")).await;
    exec(&f.pool, "UPDATE external_labels SET cts = now() - interval '2 hours', exp = now() - interval '1 hour' WHERE val = '!warn'").await;
    let (_, p) = one_post(&base, BOB, &t).await;
    assert_eq!(from_k(&p), [shown(&t, "porn", &p["indexedAt"])]);
    db.drop_db().await;
}

/// After an audience edit, a label given to the older version is
/// shown with nothing of that version: the body is the one a single
/// untimed label per value would give, whichever rows give it, across
/// edits, an edit back and a record written again at the rkey; expiry
/// counts from when the version read was stored.
#[tokio::test]
async fn nothing_of_another_version_is_served() {
    let test = "shown-labels-versions";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    bind(&f.pool).await;
    let l1 = f.audience(ALICE, "3kaudl111111", Some("list"), &[CAROL]).await;
    let l2 = f.audience(ALICE, "3kaudl222222", Some("list"), &[BOB, CAROL]).await;
    let rkey = "3kshown22222";
    let t = format!("at://{ALICE}/{NSID_POST_PRIVATE}/{rkey}");
    let first = f.post_record(ALICE, rkey, &l1, None).await;
    let second = f.post_record(ALICE, rkey, &l2, None).await;
    put(&f, rkey, REV, "bafyold", first.clone()).await;
    f.ready_all().await;
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let pool = f.pool.clone();
    // The rows given as `(cid, val, neg, cts, exp)`, then the reader's body.
    let body_with = |reader: &'static str, rows: Vec<(&'static str, &'static str, bool, &'static str, &'static str)>| {
        let (pool, base, t) = (pool.clone(), base.clone(), t.clone());
        async move {
            exec(&pool, "DELETE FROM external_labels").await;
            for (cid, val, neg, cts, exp) in rows {
                label(&pool, K, &t, cid, val, neg, cts, exp).await;
            }
            one_post(&base, reader, &t).await
        }
    };
    let reference = |reader: &'static str| body_with(reader, vec![("", "porn", false, NOW, NEVER)]);
    let given = "'2026-07-15T03:04:05Z'::timestamptz";

    label(&f.pool, K, &t, "bafyold", "porn", false, given, NEVER).await;
    put(&f, rkey, REV2, "bafynew", second.clone()).await;
    let (body, p) = one_post(&base, BOB, &t).await;
    assert_eq!(p["cid"], "bafynew", "{body}");
    assert_eq!(from_k(&p), [shown(&t, "porn", &p["indexedAt"])], "{body}");
    let (cid_at, indexed_at): (DateTime<Utc>, DateTime<Utc>) =
        sqlx::query_as("SELECT cid_at, indexed_at FROM private_posts WHERE uri = $1").bind(&t).fetch_one(&f.pool).await.expect("row");
    assert!(!body.contains("\"bafyold\"") && !body.contains("2026-07-15"), "{body}");
    // The new CID's sighting is served only as `editedAt`, never as anything else.
    assert_eq!(p["editedAt"], crate::hydration::ts(cid_at), "{body}");
    assert!(cid_at == indexed_at || body.matches(&crate::hydration::ts(cid_at)).count() == 1, "{body}");

    let (want, _) = reference(BOB).await;
    for (case, rows) in [
        ("at the old CID", vec![("bafyold", "porn", false, given, NEVER)]),
        ("at the new CID", vec![("bafynew", "porn", false, given, NEVER)]),
        ("with no CID", vec![("", "porn", false, given, NEVER)]),
        ("at both and with none", vec![("bafyold", "porn", false, given, NEVER), ("bafynew", "porn", false, NOW, NEVER), ("", "porn", false, given, NEVER)]),
        ("temporary and not", vec![("", "porn", false, NOW, "now() + interval '1 hour'"), ("bafyold", "porn", false, given, NEVER)]),
        ("one of two negated", vec![("bafyold", "porn", true, given, NEVER), ("bafynew", "porn", false, NOW, NEVER)]),
    ] {
        assert_eq!(body_with(BOB, rows).await.0, want, "{case}");
    }
    // The temporary row run out, the other still there.
    exec(&f.pool, &format!("UPDATE private_posts SET cid_at = now() - interval '3 hours' WHERE uri = '{t}'")).await;
    let rows = vec![("", "porn", false, "now() - interval '2 hours'", "now() - interval '1 hour'"), ("bafyold", "porn", false, given, NEVER)];
    assert_eq!(body_with(BOB, rows).await.0, reference(BOB).await.0, "temporary and not, after the hour");
    let (none, p) = body_with(BOB, vec![]).await;
    assert!(from_k(&p).is_empty());
    let both = vec![("bafyold", "porn", true, given, NEVER), ("bafynew", "porn", true, NOW, NEVER)];
    assert_eq!(body_with(BOB, both).await.0, none, "both negated");

    // A day's label on the old version, given 30 hours ago: shown for a
    // day from this version's store, past its own end, then gone.
    let day = vec![("bafyold", "porn", false, "now() - interval '30 hours'", "now() - interval '6 hours'")];
    exec(&f.pool, &format!("UPDATE private_posts SET cid_at = now() - interval '1 hour' WHERE uri = '{t}'")).await;
    assert_eq!(body_with(BOB, day.clone()).await.0, reference(BOB).await.0, "within a day of the store");
    exec(&f.pool, &format!("UPDATE private_posts SET cid_at = now() - interval '25 hours' WHERE uri = '{t}'")).await;
    assert_eq!(body_with(BOB, day.clone()).await.0, none, "a day after the store");
    // A further edit brings it back for a day.
    put(&f, rkey, REV3, "bafynewer", second.clone()).await;
    let (want, _) = reference(BOB).await;
    assert_eq!(body_with(BOB, day.clone()).await.0, want, "after a further edit");
    // Given since this version, temporary: its own end.
    let since = vec![("bafynewer", "porn", false, NOW, "now() + interval '1 hour'")];
    assert_eq!(body_with(BOB, since).await.0, want, "given since");
    exec(&f.pool, &format!("UPDATE private_posts SET cid_at = now() - interval '3 hours' WHERE uri = '{t}'")).await;
    let ran_out = vec![("bafynewer", "porn", false, "now() - interval '2 hours'", "now() - interval '1 hour'")];
    let (gone, p) = body_with(BOB, ran_out).await;
    assert!(from_k(&p).is_empty(), "{gone}");

    // An edit back to the first audience and CID, read by a reader of both,
    // with a label given at that CID during its first stint.
    put(&f, rkey, "3kaaaaaaaaad2", "bafyold", first.clone()).await;
    let (want, p) = reference(CAROL).await;
    assert_eq!(p["cid"], "bafyold");
    assert_eq!(body_with(CAROL, vec![("bafyold", "porn", false, given, NEVER)]).await.0, want, "an edit back");

    // Deleted and written again at the rkey: the old record's labels.
    f.apply_op(ALICE, Action::Delete, NSID_POST_PRIVATE, rkey, "3kaaaaaaaaae2", None).await;
    put(&f, rkey, "3kaaaaaaaaaf2", "bafyreborn", second.clone()).await;
    let (want, p) = reference(BOB).await;
    assert_eq!(p["cid"], "bafyreborn", "{want}");
    let old = vec![("bafyold", "porn", false, given, NEVER), ("bafynew", "porn", false, given, NEVER)];
    assert_eq!(body_with(BOB, old).await.0, want, "written again at the rkey");
    db.drop_db().await;
}

/// Every private path carries `K`'s labels on every view of a
/// labelled post to a reader; an outsider's answers, a quote of the
/// labelled post among them, name neither `K` nor its values and are what
/// they are with no rows; a request with no hits runs no label statement.
#[tokio::test]
async fn every_path_carries_them_for_a_reader_only() {
    let test = "shown-labels-paths";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    bind(&f.pool).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let aud_open = f.audience(ALICE, "3kaudopen222", Some("list"), &[BOB, DAVE]).await;
    let aud_bob = f.audience(BOB, "3kaudbob2222", Some("list"), &[ALICE, CAROL]).await;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let quote = |uri: &str| json!({"$type": format!("{KLEX}#embedRecord"), "record": {"uri": uri, "cid": "bafyany"}});
    let v = f.post_with(ALICE, "3kshownv2222", &aud, json!({"facets": [mention(BOB)], "createdAt": now})).await;
    let mut reply = f.record_with(ALICE, "3kshownr2222", &aud, &json!({"createdAt": now})).await;
    reply["reply"] = json!({"root": {"uri": v, "cid": "bafy3kshownv2222"}, "parent": {"uri": v, "cid": "bafy3kshownv2222"}});
    f.ingest(ALICE, NSID_POST_PRIVATE, "3kshownr2222", reply).await;
    let r = format!("at://{ALICE}/{NSID_POST_PRIVATE}/3kshownr2222");
    let q = f.post_with(ALICE, "3kshownq2222", &aud, json!({"embed": quote(&v), "createdAt": now})).await;
    let open = f.post_with(ALICE, "3kshownqo222", &aud_open, json!({"embed": quote(&v), "createdAt": now})).await;
    let bp = f.post_with(BOB, "3kshownbp222", &aud_bob, json!({"createdAt": now})).await;
    f.ingest(CAROL, LIKE, "3klikecarol2", subject_record(LIKE, &bp, "2026-10-01T10:00:00Z")).await;
    exec(&f.pool, &follow_sql(BOB, ALICE)).await;
    exec(&f.pool, &follow_sql(DAVE, ALICE)).await;
    f.ready_all().await;
    let labelled = [v.clone(), r.clone(), q.clone(), bp.clone()];
    for u in &labelled {
        label(&f.pool, K, u, "", "porn", false, NOW, NEVER).await;
    }
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    assert_eq!(post(&base, CREATE_BOOKMARK, &json!({"uri": v, "cid": "bafy3kshownv2222"}), BOB).await.0, 200);

    // The reader.
    let reads: Vec<(&str, &str, String, Vec<&String>)> = vec![
        ("getPosts", POSTS, format!("uris={v}&uris={q}"), vec![&v, &q]),
        ("getPostThread, a reply", THREAD, format!("uri={r}"), vec![&r, &v]),
        ("getPostThread, the root", THREAD, format!("uri={v}"), vec![&v, &r]),
        ("getTimeline", TIMELINE, "limit=50".to_string(), vec![&v, &r, &q]),
        ("getAuthorFeed", FEED, format!("actor={ALICE}&limit=50"), vec![&v, &r, &q]),
        ("getBookmarks", GET_BOOKMARKS, String::new(), vec![&v]),
        ("getQuotes", GET_QUOTES, format!("uri={v}"), vec![&q, &v]),
        ("getReplies", GET_REPLIES, format!("uri={v}"), vec![&r]),
        ("searchPosts", SEARCH, "q=3kshownv2222".to_string(), vec![&v]),
        ("listNotifications", LIST_NOTIFICATIONS, String::new(), vec![&v, &bp]),
    ];
    for (what, method, query, wanted) in &reads {
        let (body, page, _) = json_of(&base, method, query, BOB).await;
        let mut found = Vec::new();
        views(&page, &mut found);
        for view in &found {
            let uri = view["uri"].as_str().expect("uri");
            let k = from_k(view);
            if labelled.iter().any(|u| u == uri) {
                assert_eq!(k.len(), 1, "{what}: {uri} in {body}");
                assert_eq!((k[0]["val"].as_str(), k[0]["uri"].as_str()), (Some("porn"), Some(uri)), "{what}: {body}");
                if view.get("reason").is_none() {
                    assert_eq!(k[0], shown(uri, "porn", &view["indexedAt"]), "{what}: {body}");
                }
            } else {
                assert!(k.is_empty(), "{what}: {uri} in {body}");
            }
        }
        for uri in wanted {
            assert!(found.iter().any(|view| view["uri"] == uri.as_str()), "{what}: {uri} in {body}");
        }
    }
    // The reply context and the quoted record, by name.
    let (_, page, _) = json_of(&base, TIMELINE, "limit=50", BOB).await;
    let item = page["feed"].as_array().expect("feed").iter().find(|i| i["uri"] == r.as_str()).expect("the reply").clone();
    for side in ["root", "parent"] {
        assert_eq!(from_k(&item["reply"][side]).len(), 1, "{side}: {item}");
    }
    let (_, posts) = posts_of(&base, BOB, &[&q]).await;
    let record = &posts[0]["embed"]["record"];
    assert_eq!(record["$type"], "app.bsky.embed.record#viewRecord", "{record}");
    assert_eq!(from_k(record), [shown(&v, "porn", &record["indexedAt"])]);
    let (page, _) = notifications_of(&base, BOB, "").await;
    let like = page["notifications"].as_array().expect("list").iter().find(|n| n["reason"] == "like").expect("like").clone();
    assert_eq!(from_k(&like["reasonSubjectPost"]).len(), 1, "{like}");

    // The outsider: a request with no hits runs no label statement.
    let runs = hooks::arm(hooks::SHOWN_LABELS_RUN, &format!("{}/statement", db.name()));
    let (status, body, _) = get(&base, POSTS, &format!("uris={v}"), DAVE, key_of(DAVE)).await;
    assert_eq!((status, body.as_str()), (200, r#"{"posts":[]}"#));
    assert_eq!(runs.hits(), 0, "no hits, no statement");
    let (_, posts) = posts_of(&base, BOB, &[&v]).await;
    assert_eq!(posts.len(), 1);
    assert_eq!(runs.hits(), 1, "a hit, one statement");
    drop(runs);
    let outsider = [
        (POSTS, format!("uris={v}&uris={open}")),
        (THREAD, format!("uri={v}")),
        (TIMELINE, "limit=50".to_string()),
        (FEED, format!("actor={ALICE}&limit=50")),
        (GET_QUOTES, format!("uri={v}")),
        (GET_REPLIES, format!("uri={v}")),
        (SEARCH, "q=3kshownv2222".to_string()),
        (LIST_NOTIFICATIONS, String::new()),
    ];
    let mut with_rows = Vec::new();
    for (method, query) in &outsider {
        let (status, body, _) = get(&base, method, query, DAVE, key_of(DAVE)).await;
        assert!(!body.contains(K) && !body.contains("porn"), "{method}: {body}");
        with_rows.push((status, uncursored(&body)));
    }
    let (_, posts) = posts_of(&base, DAVE, &[&open]).await;
    assert_eq!(posts[0]["embed"]["record"]["$type"], "app.bsky.embed.record#viewNotFound", "{posts:?}");
    exec(&f.pool, "DELETE FROM external_labels").await;
    for ((method, query), before) in outsider.iter().zip(&with_rows) {
        let (status, body, _) = get(&base, method, query, DAVE, key_of(DAVE)).await;
        assert_eq!(&(status, uncursored(&body)), before, "{method}?{query}");
    }
    db.drop_db().await;
}

/// With the label statement failing, a reader's read is an error,
/// never a view without the labels.
#[tokio::test]
async fn a_failed_label_read_fails_the_request() {
    let test = "shown-labels-error";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    bind(&f.pool).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let t = f.private_post(ALICE, "3kshown33333", &aud, None).await;
    label(&f.pool, K, &t, "", "porn", false, NOW, NEVER).await;
    f.ready_all().await;
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let fail = hooks::arm(hooks::SHOWN_LABELS_FAIL, &format!("{}/statement", db.name()));
    let (status, body, _) = get(&base, POSTS, &format!("uris={t}"), BOB, BOB_KEY).await;
    assert!(status >= 500 && !body.contains("posts"), "{status}: {body}");
    drop(fail);
    let (_, p) = one_post(&base, BOB, &t).await;
    assert_eq!(from_k(&p).len(), 1);
    db.drop_db().await;
}

/// The enforcement values are never shown (`!suspend` on a
/// post is not enforced and the post reads; `!hide` and `!takedown` make
/// it a miss); an unverified row, a public service's row, and a service
/// taken off the list show nothing.
#[tokio::test]
async fn enforcement_values_and_unbound_rows_are_never_shown() {
    let test = "shown-labels-enforced";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    bind(&f.pool).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let t = f.private_post(ALICE, "3kshown44444", &aud, None).await;
    f.ready_all().await;
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    label(&f.pool, K, &t, "", "!suspend", false, NOW, NEVER).await;
    let (body, p) = one_post(&base, BOB, &t).await;
    assert!(from_k(&p).is_empty() && !body.contains("!suspend"), "{body}");
    for val in ["!hide", "!takedown"] {
        label(&f.pool, K, &t, "", val, false, NOW, NEVER).await;
        let (body, p) = one_post(&base, BOB, &t).await;
        assert!(p.is_null() && !body.contains(val), "{val}: {body}");
        exec(&f.pool, &format!("DELETE FROM external_labels WHERE val = '{val}'")).await;
    }
    sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, 'porn', false, now(), false, 1)")
        .bind(K)
        .bind(&t)
        .execute(&f.pool)
        .await
        .expect("unverified");
    label(&f.pool, P, &t, "", "gore", false, NOW, NEVER).await;
    let (body, p) = one_post(&base, BOB, &t).await;
    assert!(from_k(&p).is_empty() && !body.contains("porn") && !body.contains("gore"), "{body}");
    exec(&f.pool, "DELETE FROM external_labels").await;
    label(&f.pool, K, &t, "", "porn", false, NOW, NEVER).await;
    assert_eq!(from_k(&one_post(&base, BOB, &t).await.1).len(), 1);
    sources::sync(&f.pool, &[(P.to_string(), Role::Public)]).await.expect("unbind");
    let (body, p) = one_post(&base, BOB, &t).await;
    assert!(from_k(&p).is_empty(), "taken off the list: {body}");
    db.drop_db().await;
}

/// A private read names no labeler in a header and ignores
/// `atproto-accept-labelers`; public reads and `queryLabels` naming the
/// post carry none of `K`'s labels.
#[tokio::test]
async fn no_header_and_no_public_answer_carries_them() {
    let test = "shown-labels-headers";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    bind(&f.pool).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let t = f.private_post(ALICE, "3kshown55555", &aud, None).await;
    label(&f.pool, K, &t, "", "porn", false, NOW, NEVER).await;
    f.ready_all().await;
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let (plain, _) = one_post(&base, BOB, &t).await;
    for accepted in [K, P] {
        let token = mint(&signing_key(BOB_KEY), BOB, &format!("did:web:{AUDIENCE_HOST}"), Some(POSTS));
        let r = reqwest::Client::new()
            .get(format!("{base}/xrpc/{POSTS}?uris={t}"))
            .header("authorization", format!("Bearer {token}"))
            .header("atproto-accept-labelers", accepted)
            .send()
            .await
            .expect("request");
        assert!(r.headers().get("atproto-content-labelers").is_none(), "{accepted}");
        assert_eq!(r.text().await.expect("body"), plain, "{accepted}");
    }
    let posts = f.app.hydrator.get_posts(&crate::hydration::Viewer::anonymous(), &crate::xrpc::pools::Requester::test(), std::slice::from_ref(&t)).await;
    if let Ok(Ok(posts)) = posts {
        let posts = posts.inner().to_string();
        assert!(!posts.contains(K) && !posts.contains("porn"), "{posts}");
    }
    for pattern in [t.clone(), format!("at://{ALICE}/*")] {
        if let Ok(Ok(found)) = f.app.hydrator.query_labels(std::slice::from_ref(&pattern), &[], 50, None).await {
            let found = found.inner().to_string();
            assert!(!found.contains(K) && !found.contains("porn"), "{pattern}: {found}");
        }
    }
    db.drop_db().await;
}

/// The feature is listed once, after `private.audiences`, and the
/// lexicon describes the labels.
#[test]
fn the_feature_and_the_lexicon() {
    let features = crate::private_tier::FEATURES;
    assert_eq!(features.iter().filter(|f| **f == "private.moderationLabels").count(), 1);
    let at = |name: &str| features.iter().position(|f| *f == name).expect(name);
    assert!(at("private.moderationLabels") > at("private.audiences"));
    let defs: Value = serde_json::from_str(&crate::test_support::repo_text("lexicons/app/nearhorizon/private/defs.json").expect("defs")).expect("json");
    let text = defs["defs"]["privatePostView"]["properties"]["labels"]["description"].as_str().expect("description");
    assert!(text.contains("kryphocron moderation services' labels other than !takedown, !suspend and !hide"), "{text}");
    assert!(text.contains("its cts is the view's indexedAt"), "{text}");
}
