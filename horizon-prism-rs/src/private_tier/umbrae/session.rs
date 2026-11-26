//! The community account's session (umbrae-communities design §5, §8):
//! linking a community by OAuth with Prism's confidential client, the space
//! calls made as the community account, its public declaration, queued
//! `removeWriter` calls, and its sync credential.
//!
//! - The session (token set, DPoP key, PDS) is sealed under
//!   `APP_UMBRAE_STATE_KEY_HEX`, bound to the community's local id; it is
//!   never unsealed into the database.
//! - A sign-in in progress is kept in memory for ten minutes.
//! - Logs carry the community's local id and an outcome word only.

use std::sync::Arc;
use std::time::{Duration, Instant};

use proto_blue::oauth::{AuthState, ClientKey, ClientKeyset, DpopAlg, OAuthClient, OAuthClientMetadata, OAuthServerMetadata, OAuthSession, TokenSet};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::Umbrae;
use super::delegations::{Entry, Status};

/// The scopes the community account is asked for: the space calls Prism
/// makes as it, and its declaration record.
pub(crate) const SCOPE: &str = "atproto repo:tools.umbrae.community.declaration rpc:com.atproto.space.getSpace?aud=* rpc:com.atproto.space.createSpace?aud=* rpc:com.atproto.space.removeWriter?aud=* rpc:com.atproto.space.getDelegationToken?aud=*";
/// How long a sign-in may take.
const PENDING_FOR: Duration = Duration::from_secs(600);
/// How often removals and renewals are looked at.
const ROUND: Duration = Duration::from_secs(60);
/// The longest wait between two tries of one removal.
const RETRY_MAX_MINS: i64 = 24 * 60;

/// A held space's credential row: id, sealed credential, expiry, issue.
type CredRow = (i64, Option<Vec<u8>>, Option<chrono::DateTime<chrono::Utc>>, Option<chrono::DateTime<chrono::Utc>>);

/// A sealed session.
#[derive(Serialize, Deserialize)]
struct Sealed {
    tokens: TokenSet,
    dpop_jwk: Value,
    pds: String,
}

/// A sign-in in progress.
pub(crate) struct Pending {
    pub id: i64,
    pub did: String,
    pub pds: String,
    pub auth: AuthState,
    pub at: Instant,
}

/// What linking ended in, for the admin page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Linked {
    Live,
    /// The space names another managing app: its ref.
    OtherApp(String),
    /// In words.
    Failed(String),
}

fn seal_aad(id: i64) -> String {
    format!("umbrae-community-session\n{id}")
}

/// An `application/x-www-form-urlencoded` body.
fn form(pairs: &[(&str, &str)]) -> Vec<u8> {
    url::form_urlencoded::Serializer::new(String::new()).extend_pairs(pairs).finish().into_bytes()
}

impl Umbrae {
    /// The confidential client: the metadata at `/umbrae/client-metadata.json`
    /// and the current client key for `private_key_jwt`. `None` without a
    /// client key or a fetcher.
    fn oauth_client(&self) -> Option<OAuthClient> {
        let keys = self.client.as_ref()?;
        let fetch = self.oauth_fetch.get()?.clone();
        let metadata: OAuthClientMetadata = serde_json::from_value(keys.metadata(&self.hostname)).ok()?;
        let key = ClientKey { alg: DpopAlg::Es256, kid: keys.current.kid.clone(), d: keys.current.signing.to_bytes().to_vec() };
        Some(OAuthClient::with_fetch_handler(metadata, fetch).with_keyset(ClientKeyset::new().with_key(key)))
    }

    fn seal_session(&self, id: i64, s: &Sealed) -> Vec<u8> {
        self.key.seal(&seal_aad(id), &serde_json::to_vec(s).unwrap_or_default())
    }

    async fn open_session(&self, id: i64) -> Result<Option<Sealed>, sqlx::Error> {
        let sealed: Option<Vec<u8>> = sqlx::query_scalar("SELECT sealed_session FROM private_umbrae_communities WHERE id = $1").bind(id).fetch_optional(&self.pool).await?.flatten();
        Ok(sealed.and_then(|b| self.key.open(&seal_aad(id), &b)).and_then(|p| serde_json::from_slice(&p).ok()))
    }

    /// Start linking `did` (design §8 steps 1–2): the community row, then a
    /// pushed authorization request signed with the client key. Returns the
    /// URL to send the operator's browser to.
    ///
    /// # Errors
    ///
    /// A plain-words problem.
    pub(crate) async fn start_link(&self, did: &str) -> Result<String, String> {
        let client = self.oauth_client().ok_or("Linking needs APP_UMBRAE_CLIENT_KEY_HEX in .env and hidden posts on.")?;
        let space = umbrae::space::community_space(did).map_err(|_| "That is not an account's DID.".to_string())?;
        let id = umbrae_sync::Directory::resolve(&self.dir, did, true).await.map_err(|_| "Prism could not look up that account just now; try again.".to_string())?;
        let pds = id.pds.trim_end_matches('/').to_string();
        let row: i64 = sqlx::query_scalar(
            "INSERT INTO private_umbrae_communities (did, space_uri, state) VALUES ($1, $2, 'linking') \
             ON CONFLICT (did) DO UPDATE SET last_error = NULL RETURNING id",
        )
        .bind(did)
        .bind(space.to_string())
        .fetch_one(&self.pool)
        .await
        .map_err(|_| "Prism could not store the community just now; try again.".to_string())?;
        let resource = client.discover_resource(&pds).await.map_err(|_| "The community account's server does not offer OAuth sign-in.".to_string())?;
        let issuer = resource.authorization_servers.and_then(|s| s.into_iter().next()).ok_or("The community account's server names no authorization server.")?;
        let server = client.discover_server(&issuer).await.map_err(|_| "The community account's authorization server could not be read.".to_string())?;
        let (url, auth) = self.push_authorization(&client, &server, did).await?;
        let state = auth.app_state.clone().ok_or("No state was made.")?;
        let mut pending = self.pending_links.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        pending.retain(|_, p| p.at.elapsed() < PENDING_FOR);
        pending.insert(state, Pending { id: row, did: did.to_string(), pds, auth, at: Instant::now() });
        Ok(url)
    }

    /// A pushed authorization request with the client's assertion (the
    /// library's own sends none, which a confidential client needs).
    async fn push_authorization(&self, client: &OAuthClient, server: &OAuthServerMetadata, did: &str) -> Result<(String, AuthState), String> {
        let par = server.pushed_authorization_request_endpoint.as_deref().ok_or("The authorization server takes no pushed requests.")?;
        let keys = self.client.as_ref().ok_or("No client key.")?;
        let pkce = proto_blue::oauth::generate_pkce();
        let dpop = proto_blue::oauth::DpopKey::generate().map_err(|_| "A key could not be made.".to_string())?;
        let state = proto_blue::oauth::dpop::generate_nonce();
        let client_id = super::client::client_id(&self.hostname);
        let redirect = format!("https://{}{}", self.hostname, super::client::CALLBACK_PATH);
        let key = ClientKey { alg: DpopAlg::Es256, kid: keys.current.kid.clone(), d: keys.current.signing.to_bytes().to_vec() };
        let send = |nonce: Option<String>| {
            let (pkce, dpop, state, client_id, redirect, key) = (&pkce, &dpop, &state, &client_id, &redirect, &key);
            async move {
                let assertion = proto_blue::oauth::build_client_assertion(key, client_id, &server.issuer).map_err(|_| "The client assertion could not be signed.".to_string())?;
                let proof = proto_blue::oauth::build_dpop_proof(dpop, "POST", par, nonce.as_deref(), None).map_err(|_| "A proof could not be signed.".to_string())?;
                let body = form(&[
                    ("response_type", "code"),
                    ("client_id", client_id),
                    ("redirect_uri", redirect),
                    ("scope", SCOPE),
                    ("state", state),
                    ("code_challenge", &pkce.challenge),
                    ("code_challenge_method", "S256"),
                    ("login_hint", did),
                    ("client_assertion_type", proto_blue::oauth::CLIENT_ASSERTION_TYPE),
                    ("client_assertion", &assertion),
                ]);
                let req = proto_blue::common::fetch::HttpRequest {
                    method: proto_blue::common::fetch::HttpMethod::Post,
                    url: par.to_string(),
                    headers: std::collections::BTreeMap::new(),
                    body: Some(body),
                }
                .with_header("content-type", "application/x-www-form-urlencoded")
                .with_header("dpop", &proof);
                let fetch = self.oauth_fetch.get().ok_or("No fetcher.")?;
                fetch.fetch(req).await.map_err(|_| "The authorization server could not be reached.".to_string())
            }
        };
        let mut resp = send(None).await?;
        if let Some(nonce) = resp.header("dpop-nonce").map(str::to_string)
            && !resp.is_success()
        {
            resp = send(Some(nonce)).await?;
        }
        if !resp.is_success() {
            return Err(format!("The authorization server refused to start the sign-in (HTTP {}).", resp.status));
        }
        let par_resp: proto_blue::oauth::ParResponse = serde_json::from_slice(&resp.body).map_err(|_| "The authorization server's answer could not be read.".to_string())?;
        let mut url = url::Url::parse(&server.authorization_endpoint).map_err(|_| "The authorization server's address is not a URL.".to_string())?;
        url.query_pairs_mut().append_pair("request_uri", &par_resp.request_uri).append_pair("client_id", &client_id);
        let _ = client;
        Ok((url.to_string(), AuthState { issuer: server.issuer.clone(), verifier: pkce.verifier.clone(), dpop_key: dpop.private_jwk.clone(), app_state: Some(state.clone()) }))
    }

    /// Finish a sign-in (design §8 step 2), then link (step 3): the token's
    /// `sub` must be the community account; its session is sealed.
    ///
    /// # Errors
    ///
    /// A plain-words problem.
    pub(crate) async fn finish_link(self: &Arc<Self>, state: &str, code: &str, iss: Option<&str>) -> Result<(i64, Linked), String> {
        let pending = self.pending_links.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(state).filter(|p| p.at.elapsed() < PENDING_FOR);
        let Some(p) = pending else { return Err("This sign-in has expired or was already used. Start again.".to_string()) };
        let client = self.oauth_client().ok_or("No client key.")?;
        let server = client.discover_server(&p.auth.issuer).await.map_err(|_| "The authorization server could not be read.".to_string())?;
        let tokens = client
            .callback_verified(code, iss, Some(&p.pds), Some(&p.did), &p.auth, &server)
            .await
            .map_err(|_| "The community account's server did not confirm the sign-in.".to_string())?;
        if tokens.sub != p.did {
            return Err("The sign-in was for another account.".to_string());
        }
        let sealed = self.seal_session(p.id, &Sealed { tokens, dpop_jwk: p.auth.dpop_key.clone(), pds: p.pds.clone() });
        sqlx::query("UPDATE private_umbrae_communities SET sealed_session = $2, last_error = NULL WHERE id = $1").bind(p.id).bind(sealed).execute(&self.pool).await.map_err(|_| "The session could not be stored.".to_string())?;
        Ok((p.id, self.link(p.id).await))
    }

    /// One XRPC call as community `id`, through its session: refreshed when
    /// expired (and sealed again), retried once with a new DPoP nonce.
    async fn as_community(&self, id: i64, method: &str, nsid: &str, query: &[(&str, &str)], body: Option<&Value>) -> Result<(u16, Value), String> {
        let s = self.open_session(id).await.map_err(|_| "db")?.ok_or("no_session")?;
        let client = self.oauth_client().ok_or("no_client")?;
        let dpop = proto_blue::oauth::client::dpop_key_from_jwk(&s.dpop_jwk).map_err(|_| "dpop_key")?;
        let fetch = self.oauth_fetch.get().ok_or("no_fetch")?.clone();
        let session = OAuthSession::with_fetch_handler(s.tokens.clone(), dpop, client.dpop_nonces().clone(), fetch);
        if session.is_expired() {
            let server = client.discover_server(&s.tokens.issuer).await.map_err(|_| "issuer")?;
            session.refresh(&client, &server).await.map_err(|_| "refresh")?;
            let renewed = Sealed { tokens: session.token_set(), dpop_jwk: s.dpop_jwk.clone(), pds: s.pds.clone() };
            let _ = sqlx::query("UPDATE private_umbrae_communities SET sealed_session = $2 WHERE id = $1").bind(id).bind(self.seal_session(id, &renewed)).execute(&self.pool).await;
        }
        let mut url = url::Url::parse(&format!("{}/xrpc/{nsid}", s.pds)).map_err(|_| "url")?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut last = None;
        for _ in 0..2 {
            let resp = match (method, body) {
                ("POST", Some(b)) => session.post(url.as_str(), b).await,
                _ => session.get(url.as_str()).await,
            }
            .map_err(|_| "unreachable")?;
            let nonce = resp.status == 401 && resp.header("www-authenticate").is_some_and(|w| w.contains("use_dpop_nonce"));
            let v: Value = serde_json::from_slice(&resp.body).unwrap_or(Value::Null);
            last = Some((resp.status, v));
            if !nonce {
                break;
            }
        }
        last.ok_or_else(|| "unreachable".to_string())
    }

    /// Link community `id` (design §8 step 3): the space found or made with
    /// this Prism's ref, the declaration written while listed, and a sync
    /// credential from the community's own delegation.
    pub(crate) async fn link(self: &Arc<Self>, id: i64) -> Linked {
        let outcome = self.link_inner(id).await;
        let (state, error) = match &outcome {
            Linked::Live => ("live", None),
            Linked::OtherApp(app) => ("linking", Some(format!("its space names another managing app: {app}"))),
            Linked::Failed(why) => ("linking", Some(why.clone())),
        };
        let _ = sqlx::query("UPDATE private_umbrae_communities SET state = CASE WHEN state = 'live' AND $2 <> 'live' THEN state ELSE $2 END, last_error = $3 WHERE id = $1")
            .bind(id)
            .bind(state)
            .bind(error)
            .execute(&self.pool)
            .await;
        let _ = self.community_changed(id).await;
        tracing::info!(event = "umbrae_community_link", community = id, outcome = match &outcome { Linked::Live => "live", Linked::OtherApp(_) => "other_app", Linked::Failed(_) => "failed" }, "a community link ran");
        outcome
    }

    async fn link_inner(self: &Arc<Self>, id: i64) -> Linked {
        let row: Option<(String, String, bool)> = match sqlx::query_as("SELECT did, space_uri, listed FROM private_umbrae_communities WHERE id = $1").bind(id).fetch_optional(&self.pool).await {
            Ok(r) => r,
            Err(_) => return Linked::Failed("the database could not be read".to_string()),
        };
        let Some((did, space, listed)) = row else { return Linked::Failed("no such community".to_string()) };
        let own = self.own_ref();
        match self.as_community(id, "GET", "com.atproto.space.getSpace", &[("space", &space)], None).await {
            Ok((200, got)) => {
                let app = got.pointer("/policy/managingApp").and_then(Value::as_str).unwrap_or_default().to_string();
                if app != own {
                    return Linked::OtherApp(if app.is_empty() { "none (not a managed space)".to_string() } else { app });
                }
            }
            Ok((400 | 404, v)) if v["error"].as_str().is_some_and(|e| e.contains("NotFound")) => {
                let body = json!({
                    "spaceType": umbrae::SPACE_TYPE,
                    "skey": umbrae_lexicons::COMMUNITY_SKEY,
                    "policy": {"$type": "com.atproto.managedspace.policy", "managingApp": own, "publishPolicy": true},
                });
                match self.as_community(id, "POST", "com.atproto.space.createSpace", &[], Some(&body)).await {
                    Ok((200, _)) => {}
                    Ok((status, v)) => return Linked::Failed(format!("createSpace answered HTTP {status} {}", v["error"].as_str().unwrap_or_default())),
                    Err(word) => return Linked::Failed(format!("createSpace failed ({word})")),
                }
            }
            Ok((status, v)) => return Linked::Failed(format!("getSpace answered HTTP {status} {}", v["error"].as_str().unwrap_or_default())),
            Err(word) => return Linked::Failed(format!("getSpace failed ({word})")),
        }
        if let Err(why) = self.write_declaration(id, &did, listed).await {
            return Linked::Failed(why);
        }
        if let Err(why) = self.renew_credential(id, &did, &space).await {
            return Linked::Failed(why);
        }
        Linked::Live
    }

    /// The declaration (design §8): written at `self` in the community's
    /// public repo while listed, deleted when not.
    async fn write_declaration(&self, id: i64, did: &str, listed: bool) -> Result<(), String> {
        let got = if listed {
            let record = json!({"$type": umbrae_lexicons::COMMUNITY_DECLARATION, "managingApp": self.own_ref(), "createdAt": crate::hydration::ts(chrono::Utc::now())});
            let body = json!({"repo": did, "collection": umbrae_lexicons::COMMUNITY_DECLARATION, "rkey": umbrae_lexicons::SELF_RKEY, "record": record});
            self.as_community(id, "POST", "com.atproto.repo.putRecord", &[], Some(&body)).await
        } else {
            let body = json!({"repo": did, "collection": umbrae_lexicons::COMMUNITY_DECLARATION, "rkey": umbrae_lexicons::SELF_RKEY});
            self.as_community(id, "POST", "com.atproto.repo.deleteRecord", &[], Some(&body)).await
        };
        match got {
            Ok((200, _)) => Ok(()),
            Ok((status, _)) => Err(format!("the declaration answered HTTP {status}")),
            Err(word) => Err(format!("the declaration failed ({word})")),
        }
    }

    /// A fresh sync credential for the community's space, from its own
    /// delegation, through the usual exchange.
    async fn renew_credential(self: &Arc<Self>, id: i64, did: &str, space: &str) -> Result<(), String> {
        let token = match self.as_community(id, "GET", "com.atproto.space.getDelegationToken", &[("space", space)], None).await {
            Ok((200, v)) => v["token"].as_str().map(str::to_string).ok_or("getDelegationToken gave no token")?,
            Ok((status, _)) => return Err(format!("getDelegationToken answered HTTP {status}")),
            Err(word) => return Err(format!("getDelegationToken failed ({word})")),
        };
        match Arc::clone(self).one(did.to_string(), Entry { space: space.to_string(), token }).await {
            Status::Ok => Ok(()),
            other => Err(format!("the credential exchange was {}", other.word())),
        }
    }

    /// Unlink community `id` (design §8): the declaration deleted while the
    /// session still works, then the session dropped. Membership answers
    /// keep working; removals can't reach `removeWriter` until it is linked
    /// again.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn unlink(&self, id: i64) -> Result<(), sqlx::Error> {
        let did: Option<String> = sqlx::query_scalar("SELECT did FROM private_umbrae_communities WHERE id = $1").bind(id).fetch_optional(&self.pool).await?;
        if let Some(did) = did {
            let _ = self.write_declaration(id, &did, false).await;
        }
        sqlx::query("UPDATE private_umbrae_communities SET sealed_session = NULL, state = 'unlinked' WHERE id = $1").bind(id).execute(&self.pool).await?;
        self.community_changed(id).await
    }

    /// Listed on or off: the declaration written or deleted at once.
    ///
    /// # Errors
    ///
    /// A plain-words problem.
    pub(crate) async fn set_listed(&self, id: i64, listed: bool) -> Result<(), String> {
        let did: Option<String> = sqlx::query_scalar("UPDATE private_umbrae_communities SET listed = $2 WHERE id = $1 RETURNING did").bind(id).bind(listed).fetch_optional(&self.pool).await.map_err(|_| "db".to_string())?;
        let Some(did) = did else { return Err("no such community".to_string()) };
        self.write_declaration(id, &did, listed).await
    }

    /// One round of the communities' background work: due removals, and
    /// a fresh credential for a community whose space is due.
    async fn communities_round(self: &Arc<Self>) -> Result<(), sqlx::Error> {
        let due: Vec<(i64, String, i32, String)> = sqlx::query_as(
            "SELECT r.community_id, r.did, r.tries, c.space_uri FROM private_umbrae_community_removals r \
             JOIN private_umbrae_communities c ON c.id = r.community_id \
             WHERE r.due_at <= now() AND c.sealed_session IS NOT NULL ORDER BY r.due_at LIMIT 20",
        )
        .fetch_all(&self.pool)
        .await?;
        for (id, did, tries, space) in due {
            let body = json!({"space": space, "repo": did});
            let word = match self.as_community(id, "POST", "com.atproto.space.removeWriter", &[], Some(&body)).await {
                Ok((200, _)) => None,
                Ok((status, v)) if status < 500 && v["error"].as_str().is_some_and(|e| e.contains("NotFound")) => None,
                Ok((status, _)) => Some(if status >= 500 { "unavailable" } else { "refused" }),
                Err(_) => Some("unreachable"),
            };
            match word {
                None => {
                    sqlx::query("DELETE FROM private_umbrae_community_removals WHERE community_id = $1 AND did = $2").bind(id).bind(&did).execute(&self.pool).await?;
                    tracing::info!(event = "umbrae_removal", community = id, outcome = "ok", "a removed member is no longer a writer");
                }
                Some(w) => {
                    let base = i64::from(self.cfg.communities.removal_retry_mins.max(1));
                    let wait = base.saturating_mul(1_i64 << tries.clamp(0, 10)).min(RETRY_MAX_MINS);
                    sqlx::query("UPDATE private_umbrae_community_removals SET tries = tries + 1, last_error_word = $3, due_at = now() + make_interval(mins => $4::int) WHERE community_id = $1 AND did = $2")
                        .bind(id)
                        .bind(&did)
                        .bind(w)
                        .bind(i32::try_from(wait).unwrap_or(i32::MAX))
                        .execute(&self.pool)
                        .await?;
                    tracing::warn!(event = "umbrae_removal", community = id, outcome = w, "a removeWriter call failed; it is tried again later");
                }
            }
        }
        // Renewals: a live community whose held space's credential is due.
        let live: Vec<(i64, String, String)> = sqlx::query_as("SELECT id, did, space_uri FROM private_umbrae_communities WHERE state = 'live' AND sealed_session IS NOT NULL").fetch_all(&self.pool).await?;
        let now = chrono::Utc::now();
        for (id, did, space) in live {
            let row: Option<CredRow> =
                sqlx::query_as("SELECT id, sealed_cred, cred_expires, cred_issued FROM private_spaces WHERE uri = $1 AND NOT deleted").bind(&space).fetch_optional(&self.pool).await?;
            let due = row.is_none_or(|(sid, sealed, exp, issued)| {
                let live = self.credential(sid, sealed.as_deref()).is_some_and(|c| !c.needs_renewal(super::unix_now(), 0));
                super::delegations::due(live, exp, issued, now)
            });
            if due && let Err(why) = self.renew_credential(id, &did, &space).await {
                tracing::warn!(event = "umbrae_community_renewal", community = id, outcome = "failed", "a community's credential could not be renewed");
                let _ = sqlx::query("UPDATE private_umbrae_communities SET last_error = $2 WHERE id = $1").bind(id).bind(why).execute(&self.pool).await;
            }
        }
        Ok(())
    }

    /// Run the communities' rounds until aborted.
    pub(crate) async fn run_communities(self: Arc<Self>) {
        let mut tick = tokio::time::interval(ROUND);
        loop {
            tick.tick().await;
            if let Err(error) = self.communities_round().await {
                tracing::warn!(event = "umbrae_communities_round_failed", %error, "the communities' round could not read its rows");
            }
        }
    }
}
