//! A space host and directory in one, for tests: real credentials, MACs,
//! archives and op logs, from `umbrae-core`'s own primitives.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures::future::BoxFuture;
use p256::SecretKey;
use serde_json::{Value, json};
use umbrae_core::cid::Cid;
use umbrae_core::commit::Commit;
use umbrae_core::drisl::{self, Value as D};
use umbrae_core::mac::{self, MacProfile};
use umbrae_core::policy::{MEMBER_RECORD, MemberAccess, POLICY_RECORD, POLICY_RECORD_RKEY, Policy, did_to_record_key};
use umbrae_core::tokens::{self, Signer};
use umbrae_core::uri::SpaceRef;
use umbrae_core::{LtHash, didkey, kem, repo_archive};
use umbrae_sync::{Identity, Request, ResolveError, Response, TransportError};

use super::directory::{Dir, Resolve};
use super::transport::{Net, Wire};

pub(crate) const PDS: &str = "https://pds.example";

/// One account: its signing and KEM keys.
pub(crate) struct Account {
    pub signer: Signer,
    pub kem: SecretKey,
}

/// `(rev, collection, rkey, cid, prev, value JSON)`.
pub(crate) type LoggedOp = (u64, String, String, Option<Cid>, Option<Cid>, Option<Value>);

/// One repo in a space.
#[derive(Default, Clone)]
pub(crate) struct RepoData {
    pub rev: u64,
    /// `(collection, rkey)` → DRISL bytes.
    pub records: BTreeMap<(String, String), Vec<u8>>,
    /// `(rev, collection, rkey, cid, prev, value JSON)`.
    pub ops: Vec<LoggedOp>,
}

/// One space.
#[derive(Default, Clone)]
pub(crate) struct SpaceData {
    pub repos: BTreeMap<String, RepoData>,
    pub deleted: bool,
}

#[derive(Default)]
pub(crate) struct State {
    pub accounts: HashMap<String, Arc<Account>>,
    pub spaces: HashMap<String, SpaceData>,
    /// Repos whose reads are refused with this XRPC error (a held account).
    pub refused: HashMap<String, &'static str>,
    /// Refuse `listWriters` with this error.
    pub refuse_list: Option<&'static str>,
    /// Refuse `authorizeSpaceSync` with this error.
    pub refuse_authorize: Option<&'static str>,
    /// Every `authorizeSpaceSync` body, in order.
    pub authorized: Vec<Value>,
    /// Credentials' lifetime.
    pub ttl: i64,
    /// Notify registrations: space → (endpoint, token).
    pub registrations: HashMap<String, (String, String)>,
    /// Requests seen, by NSID.
    pub seen: Vec<&'static str>,
    pub next_rev: u64,
    /// Blobs: cid → bytes.
    pub blobs: HashMap<String, Vec<u8>>,
    /// When set, `authorizeSpaceSync` first sends its notify registration's
    /// `confirmRegistration` body here, as the reference PDS does, and is
    /// refused `RegistrationNotConfirmed` unless it answers true.
    pub confirm: Option<ConfirmHook>,
    /// Records the host took down, as `(repo, collection, rkey)`: their
    /// repo's `getRepo` and `listRepoOps` answer `RecordsTakendown`, and
    /// `listRecords` lists the rest (atproto-pds, Umbrae v0.9.0).
    pub taken: std::collections::HashSet<(String, String, String)>,
    /// Accounts whose `#atproto_pds` is not [`PDS`]: they moved.
    pub moved: HashMap<String, String>,
    /// `authorizeSpaceSync` answers this long after the request, issuing
    /// its credential when it answers: a slow host.
    pub authorize_delay: Option<std::time::Duration>,
}

/// A `confirmRegistration` receiver: the body in, matched out.
pub(crate) type ConfirmHook = Arc<dyn Fn(Vec<u8>) -> BoxFuture<'static, bool> + Send + Sync>;

/// The fake. Cheap to clone.
#[derive(Clone, Default)]
pub(crate) struct Host(pub Arc<Mutex<State>>);

/// A TID-shaped revision from a counter, sortable.
pub(crate) fn tid(n: u64) -> String {
    const CHARS: &[u8] = b"234567abcdefghijklmnopqrstuvwxyz";
    let mut out = vec![b'3'];
    for i in (0..12).rev() {
        out.push(CHARS[usize::try_from((n >> (i * 5)) & 31).unwrap_or(0)]);
    }
    String::from_utf8(out).unwrap_or_default()
}

/// A value's DRISL bytes and CID, from lexicon JSON.
pub(crate) fn encode(v: &Value) -> (Vec<u8>, Cid) {
    let map = umbrae_sync::json::to_map(v).expect("a map");
    let bytes = drisl::encode(&D::Map(map)).expect("encodes");
    let cid = Cid::for_drisl(&bytes);
    (bytes, cid)
}

fn reply(status: u16, body: &Value) -> Response {
    Response { status, headers: vec![], body: body.to_string().into_bytes() }
}

fn query<'a>(req: &'a Request, key: &str) -> Option<&'a str> {
    req.query.iter().find(|(k, _)| *k == key).map(|(_, v)| v.as_str())
}

impl Host {
    pub(crate) fn new() -> Self {
        let h = Self::default();
        {
            let mut s = h.0.lock().expect("lock");
            s.ttl = 600;
            s.next_rev = 1;
        }
        h
    }

    /// The wire and directory over this host.
    pub(crate) fn parts(&self) -> (Wire, Dir) {
        (Wire::new(Arc::new(self.clone()), 16 * 1024 * 1024), Dir(Arc::new(self.clone())))
    }

    pub(crate) fn account(&self, did: &str) -> Arc<Account> {
        let mut s = self.0.lock().expect("lock");
        Arc::clone(s.accounts.entry(did.to_string()).or_insert_with(|| {
            Arc::new(Account { signer: Signer::P256(p256::ecdsa::SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng)), kem: SecretKey::random(&mut p256::elliptic_curve::rand_core::OsRng) })
        }))
    }

    /// A delegation `did` signs for `space`.
    pub(crate) fn delegation(&self, did: &str, space: &SpaceRef) -> String {
        let a = self.account(did);
        tokens::create_delegation_token(did, space, &a.signer, super::unix_now())
    }

    /// Write one record (a create or update), logging the op.
    pub(crate) fn put(&self, space: &SpaceRef, repo: &str, collection: &str, rkey: &str, value: &Value) -> Cid {
        self.account(repo);
        let (bytes, cid) = encode(value);
        let mut s = self.0.lock().expect("lock");
        let rev = s.next_rev;
        s.next_rev += 1;
        let r = s.spaces.entry(space.to_string()).or_default().repos.entry(repo.to_string()).or_default();
        let prev = r.records.get(&(collection.to_string(), rkey.to_string())).map(|b| Cid::for_drisl(b));
        r.records.insert((collection.to_string(), rkey.to_string()), bytes);
        r.rev = rev;
        r.ops.push((rev, collection.to_string(), rkey.to_string(), Some(cid), prev, Some(value.clone())));
        cid
    }

    /// Delete one record, logging the op.
    #[allow(dead_code)]
    pub(crate) fn delete(&self, space: &SpaceRef, repo: &str, collection: &str, rkey: &str) {
        let mut s = self.0.lock().expect("lock");
        let rev = s.next_rev;
        s.next_rev += 1;
        let r = s.spaces.entry(space.to_string()).or_default().repos.entry(repo.to_string()).or_default();
        let prev = r.records.remove(&(collection.to_string(), rkey.to_string())).map(|b| Cid::for_drisl(&b));
        r.rev = rev;
        r.ops.push((rev, collection.to_string(), rkey.to_string(), None, prev, None));
    }

    /// Remove a repo from the writer set.
    pub(crate) fn remove_repo(&self, space: &SpaceRef, repo: &str) {
        let mut s = self.0.lock().expect("lock");
        if let Some(sp) = s.spaces.get_mut(&space.to_string()) {
            sp.repos.remove(repo);
        }
    }

    /// The group's policy and members, written into the authority's repo.
    pub(crate) fn group(&self, space: &SpaceRef, policy: &Policy, members: &[(&str, bool, bool)]) {
        let authority = space.authority().to_string();
        self.put_map(space, &authority, POLICY_RECORD, POLICY_RECORD_RKEY, &policy.policy_record());
        for (did, read, write) in members {
            self.account(did);
            self.put_map(space, &authority, MEMBER_RECORD, &did_to_record_key(did), &MemberAccess { read: *read, write: *write }.to_record());
        }
    }

    fn put_map(&self, space: &SpaceRef, repo: &str, collection: &str, rkey: &str, map: &BTreeMap<String, D>) {
        self.account(repo);
        let bytes = drisl::encode(&D::Map(map.clone())).expect("encodes");
        let mut s = self.0.lock().expect("lock");
        let rev = s.next_rev;
        s.next_rev += 1;
        let r = s.spaces.entry(space.to_string()).or_default().repos.entry(repo.to_string()).or_default();
        r.records.insert((collection.to_string(), rkey.to_string()), bytes);
        r.rev = rev;
        // No value in the log: an op log that misses one falls back to a full fetch.
        r.ops.push((rev, collection.to_string(), rkey.to_string(), Some(Cid::for_drisl(&drisl::encode(&D::Map(map.clone())).expect("e"))), None, None));
    }

    fn commit(space: &SpaceRef, repo: &str, r: &RepoData) -> Commit {
        let mut h = LtHash::new();
        for ((c, k), b) in &r.records {
            h.add_record_cid(c, k, &Cid::for_drisl(b));
        }
        Commit::from_parts(1, repo, space.clone(), &tid(r.rev), h.digest()).expect("commit")
    }

    fn mac(account: &Account, commit: &Commit, req: &Request) -> Vec<(String, String)> {
        let asked = req.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("accept-signature")).map(|(_, v)| v.as_str());
        let r = mac::parse_mac_request(asked, MacProfile::Commit).expect("parses").expect("asked");
        let secret = kem::decapsulate(&account.kem, &r.key_share).expect("decapsulates");
        let h = mac::commit_mac_headers(commit, &r, &secret);
        vec![(h.covered_name.to_string(), h.covered_value), ("signature-input".into(), h.signature_input), ("signature".into(), h.signature)]
    }

    fn answer(&self, req: &Request) -> Response {
        let mut s = self.0.lock().expect("lock");
        s.seen.push(req.nsid);
        let space_s = query(req, "space").map(str::to_string).or_else(|| req.body.as_ref().and_then(|b| b["space"].as_str().map(str::to_string))).unwrap_or_default();
        let Ok(space) = SpaceRef::parse(&space_s) else { return reply(400, &json!({"error": "InvalidRequest"})) };
        match req.nsid {
            "com.atproto.space.authorizeSpaceSync" => {
                if let Some(e) = s.refuse_authorize {
                    return reply(400, &json!({"error": e}));
                }
                if s.spaces.get(&space_s).is_some_and(|d| d.deleted) {
                    return reply(400, &json!({"error": "SpaceDeleted"}));
                }
                let body = req.body.clone().unwrap_or_default();
                s.authorized.push(body.clone());
                let key = body["credentialKey"].as_str().unwrap_or_default().to_string();
                if let (Some(e), Some(t)) = (body["notify"]["endpoint"].as_str(), body["notify"]["token"].as_str()) {
                    s.registrations.insert(space_s.clone(), (e.to_string(), t.to_string()));
                }
                let authority = s.accounts.get(space.authority()).cloned().expect("authority account");
                let cred = tokens::create_space_credential(&space, &key, &authority.signer, super::unix_now(), s.ttl).expect("credential");
                reply(200, &json!({"credential": cred}))
            }
            "com.atproto.space.listWriters" => {
                if let Some(e) = s.refuse_list {
                    return reply(400, &json!({"error": e}));
                }
                let data = s.spaces.get(&space_s).cloned().unwrap_or_default();
                let repos: Vec<Value> = data
                    .repos
                    .iter()
                    .map(|(repo, r)| {
                        let c = Self::commit(&space, repo, r);
                        json!({"$type": "com.atproto.space.defs#repoWrite", "repo": repo, "repoRev": tid(r.rev), "data": {"$bytes": STANDARD.encode(c.data())}})
                    })
                    .collect();
                reply(200, &json!({"repos": repos}))
            }
            "com.atproto.space.getRepo" | "com.atproto.space.listRepoOps" => {
                let repo = query(req, "repo").unwrap_or_default().to_string();
                if let Some(e) = s.refused.get(&repo) {
                    return reply(400, &json!({"error": e}));
                }
                if s.taken.iter().any(|(r, ..)| *r == repo) {
                    return reply(400, &json!({"error": "RecordsTakendown"}));
                }
                let Some(r) = s.spaces.get(&space_s).and_then(|d| d.repos.get(&repo)).cloned() else {
                    return reply(400, &json!({"error": "RepoNotFound"}));
                };
                let account = s.accounts.get(&repo).cloned().expect("account");
                let commit = Self::commit(&space, &repo, &r);
                let headers = Self::mac(&account, &commit, req);
                if req.nsid == "com.atproto.space.getRepo" {
                    let mut items: Vec<(String, &(String, String), &Vec<u8>)> = r.records.iter().map(|(k, b)| (format!("{}/{}", k.0, k.1), k, b)).collect();
                    items.sort_by(|a, b| a.0.cmp(&b.0));
                    let body = repo_archive::write_repo_archive(&commit, items.iter().map(|(_, k, b)| (k.0.as_str(), k.1.as_str(), b.as_slice()))).expect("archive");
                    return Response { status: 200, headers, body };
                }
                let since = query(req, "since").unwrap_or_default().to_string();
                let ops: Vec<Value> = r
                    .ops
                    .iter()
                    .filter(|o| tid(o.0) > since)
                    .map(|(rev, c, k, cid, prev, value)| {
                        let mut e = json!({"rev": tid(*rev), "collection": c, "rkey": k, "cid": cid.map(|c| c.to_string()), "prev": prev.map(|c| c.to_string())});
                        if let Some(v) = value {
                            e["value"] = v.clone();
                        }
                        e
                    })
                    .collect();
                let body = json!({"ops": ops, "commit": {"ver": 1, "repo": repo, "space": space_s, "rev": commit.rev(), "data": {"$bytes": STANDARD.encode(commit.data())}}});
                Response { status: 200, headers, body: body.to_string().into_bytes() }
            }
            "com.atproto.space.listRecords" => {
                let repo = query(req, "repo").unwrap_or_default().to_string();
                let r = s.spaces.get(&space_s).and_then(|d| d.repos.get(&repo)).cloned().unwrap_or_default();
                let records: Vec<Value> = r
                    .records
                    .iter()
                    .filter(|((c, k), _)| !s.taken.contains(&(repo.clone(), c.clone(), k.clone())))
                    .map(|((c, k), b)| json!({"collection": c, "rkey": k, "cid": Cid::for_drisl(b).to_string()}))
                    .collect();
                reply(200, &json!({"records": records}))
            }
            "com.atproto.space.getBlob" => {
                let cid = query(req, "cid").unwrap_or_default();
                match s.blobs.get(cid) {
                    Some(b) => Response { status: 200, headers: vec![], body: b.clone() },
                    None => reply(400, &json!({"error": "BlobNotFound"})),
                }
            }
            _ => reply(501, &json!({"error": "MethodNotImplemented"})),
        }
    }
}

impl Net for Host {
    fn send(&self, req: Request, cap: usize) -> BoxFuture<'_, Result<Response, TransportError>> {
        let (hook, delay) = if req.nsid == "com.atproto.space.authorizeSpaceSync" {
            let s = self.0.lock().expect("lock");
            (s.confirm.clone(), s.authorize_delay)
        } else {
            (None, None)
        };
        Box::pin(async move {
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            if let Some(hook) = hook
                && let Some(body) = req.body.as_ref().filter(|b| b["notify"].is_object())
            {
                let confirmation = json!({"space": body["space"], "token": body["notify"]["token"], "challenge": "fake-challenge"});
                if !hook(serde_json::to_vec(&confirmation).expect("json")).await {
                    return Ok(reply(400, &json!({"error": "RegistrationNotConfirmed"})));
                }
            }
            let r = self.answer(&req);
            if r.body.len() > cap { Err(TransportError::TooLarge) } else { Ok(r) }
        })
    }
}

impl Resolve for Host {
    fn resolve(&self, did: &str, _refresh: bool) -> BoxFuture<'_, Result<Identity, ResolveError>> {
        let (a, pds) = {
            let s = self.0.lock().expect("lock");
            (s.accounts.get(did).cloned(), s.moved.get(did).cloned().unwrap_or_else(|| PDS.to_string()))
        };
        Box::pin(async move {
            let a = a.ok_or(ResolveError::NotFound)?;
            Ok(Identity { pds, signing_key: Some(a.signer.did_key()), kem_key: Some(didkey::format_p256(&a.kem.public_key())), label_key: None })
        })
    }
}
