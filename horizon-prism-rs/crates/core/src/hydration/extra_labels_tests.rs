//! The labels added to a marked request's views, beside the public ones.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};

use super::testing::{LABELER, hydrator};
use super::{EXTRA_LABELS_VIEWER, ExtraLabels};
use crate::test_support::fresh_db;

const VIEWER: &str = "did:plc:extraviewervvvvvvvvvvvvv";
const OTHER: &str = "did:plc:extralabelerlllllllllllll";
const POST: &str = "at://did:plc:extraauthoraaaaaaaaaaaaa/app.bsky.feed.post/3kextra22222";

struct Extra(Vec<Value>);

#[async_trait::async_trait]
impl ExtraLabels for Extra {
    async fn labels(&self, _viewer: &str, subjects: &[String]) -> HashMap<String, Vec<Value>> {
        subjects.iter().map(|s| (s.clone(), self.0.clone())).collect()
    }
}

/// An added label whose source, subject and value a view already carries
/// is left out, as is its own repeat; another source's, or another value,
/// is added; outside a marked request none is.
#[tokio::test]
async fn an_added_label_already_carried_is_left_out() {
    let Some(db) = fresh_db("hydration_extra_labels").await else { return };
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(POST).execute(&db.pool).await.expect("label");
    let label = |src: &str, val: &str| json!({"src": src, "uri": POST, "val": val, "cts": "2026-11-13T11:00:00.000Z"});
    let h = hydrator(&db.pool, crate::aggregations::ScopeSets::default());
    h.set_extra_labels(Arc::new(Extra(vec![label(LABELER, "nudity"), label(OTHER, "nudity"), label(LABELER, "rude"), label(OTHER, "nudity")])));
    let subjects = vec![POST.to_string()];
    let pairs = |m: &HashMap<String, Vec<Value>>| -> Vec<(String, String)> {
        m.get(POST).into_iter().flatten().map(|l| (l["src"].as_str().unwrap_or_default().to_string(), l["val"].as_str().unwrap_or_default().to_string())).collect()
    };
    let plain = h.load_labels(&subjects).await.expect("labels");
    assert_eq!(pairs(&plain), [(LABELER.to_string(), "nudity".to_string())], "nothing outside a marked request");
    let marked = EXTRA_LABELS_VIEWER.scope(VIEWER.to_string(), h.load_labels(&subjects)).await.expect("labels");
    assert_eq!(pairs(&marked), [(LABELER.to_string(), "nudity".to_string()), (OTHER.to_string(), "nudity".to_string()), (LABELER.to_string(), "rude".to_string())]);
    assert_eq!(marked[POST][0], plain[POST][0], "the label already carried is kept as it was");
    db.drop_db().await;
}
