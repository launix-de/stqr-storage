// SPDX-License-Identifier: GPL-3.0-only
//! Native, synchronous STQR v3 client. See README for the supported contract.
#![forbid(unsafe_code)]
pub mod account;
mod crypto;
mod routing;
mod store;
mod wire;
pub use store::{Precondition, Scope};
mod subscription;
use crypto::{random, Credential, Key};
use routing::{redirect, Route};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
pub use subscription::{Change, Subscription};
use url::Url;
use wire::{endpoint, Encode, Read, Reply, Session};

pub type Id16 = [u8; 16];
pub type ObjectId = [u8; 32];
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("STQR status {0}")]
    Status(u64),
    #[error("invalid STQR message or owner identity")]
    Protocol,
    #[error("invalid range or condition")]
    Range,
    #[error("operation exceeds the STQR inline envelope")]
    WireLimit,
    #[error("endpoint unavailable")]
    Offline,
    #[error("operation deadline reached")]
    Timeout,
    #[error("uncertain mutation outcome {0:?}")]
    Unknown(Id16),
    #[error("subscription needs a new snapshot")]
    Resync,
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("WebSocket: {0}")]
    WebSocket(#[source] Box<tungstenite::Error>),
    #[error("authentication challenge: {0}")]
    Challenge(#[from] ureq::Error),
    #[error("crypto: {0}")]
    Crypto(#[from] openssl::error::ErrorStack),
    #[error("invalid hex: {0}")]
    Hex(#[from] hex::FromHexError),
}
impl From<tungstenite::Error> for Error {
    fn from(e: tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(e))
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Info {
    pub length: u64,
    pub flags: u32,
    pub layout: u16,
    pub runtime: Id16,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Object {
    pub info: Info,
    pub data: Vec<u8>,
}
#[derive(Debug)]
pub struct Space {
    pub used: u64,
    pub total: u64,
    pub free: u64,
    pub available: u64,
    pub quota: u64,
    pub limited: bool,
}
#[derive(Debug)]
pub struct Page {
    pub objects: Vec<(ObjectId, u64)>,
    pub after: Option<ObjectId>,
}

pub struct GenerationPage {
    pub objects: Vec<(ObjectId, u64, u64)>,
    pub after: Option<ObjectId>,
}
#[derive(Default)]
struct Pool {
    idle: HashMap<Url, Vec<Session>>,
    routes: Vec<Route>,
    pending: HashMap<Id16, (Url, Id16, u64)>,
}
/// Concurrent callers may share a client. Each call checks out its socket
/// before doing I/O. Sync takes a snapshot of acknowledged owner prefixes.
pub struct Client {
    bucket: Id16,
    cluster: Id16,
    seed: Url,
    user: String,
    credential: Arc<Credential>,
    raw: Option<bool>,
    format: String,
    key: Option<Key>,
    timeout: Duration,
    pool: Mutex<Pool>,
}
fn open_key(
    credential: &Credential,
    grant: Option<(String, String)>,
    raw: Option<bool>,
) -> Result<Option<Key>> {
    if let Some(expected) = raw {
        if grant.is_some() != expected {
            return Err(Error::Protocol);
        }
        return Ok(None);
    }
    grant.map(|(b, p)| credential.open(&b, &p)).transpose()
}
impl Client {
    pub fn connect(
        address: &str,
        user: &str,
        password: &str,
        selector: &str,
        format: &str,
        timeout: Duration,
    ) -> Result<Self> {
        if timeout.is_zero()
            || user.is_empty()
            || user.contains(':')
            || selector.is_empty()
            || format.is_empty()
        {
            return Err(Error::Protocol);
        }
        account::Account::login(address, user, password, timeout)?.open(selector, format, None)
    }
    fn open(
        account: &account::Account,
        selector: &str,
        format: &str,
        raw: Option<bool>,
    ) -> Result<Self> {
        let seed = account.seed.clone();
        let credential = account.credential.clone();
        let timeout = account.timeout;
        let user = &account.user;
        let proof = account.proof()?;
        let (s, grant) = Session::open(&seed, &proof, selector, format, timeout)?;
        let key = open_key(&credential, grant, raw)?;
        let (bucket, cluster) = (s.bucket, s.cluster);
        let mut pool = Pool::default();
        pool.idle.insert(seed.clone(), vec![s]);
        Ok(Self {
            bucket,
            cluster,
            seed,
            raw,
            user: user.clone(),
            credential,
            format: format.into(),
            key,
            timeout,
            pool: Mutex::new(pool),
        })
    }
    pub fn bucket_id(&self) -> Id16 {
        self.bucket
    }
    pub fn encrypted(&self) -> bool {
        self.key.is_some()
    }
    fn address(&self, key: ObjectId) -> Result<ObjectId> {
        match &self.key {
            Some(k) => crypto::permute(k, key, false),
            None => Ok(key),
        }
    }
    fn acquire(&self, url: &Url, node: Option<Id16>) -> Result<Session> {
        if self.seed.scheme() == "wss" && url.scheme() != "wss" {
            return Err(Error::Protocol);
        }
        let cached = self
            .pool
            .lock()
            .unwrap()
            .idle
            .get_mut(url)
            .and_then(Vec::pop);
        let s = if let Some(s) = cached {
            s
        } else {
            let ch = wire::challenge(
                if self.raw.is_some() { &self.seed } else { url },
                &self.user,
                self.timeout,
            )?;
            let proof = self.credential.sign(&self.user, &ch.salt, &ch.nonce)?;
            let (s, grant) = Session::open(
                url,
                &proof,
                &hex::encode(self.bucket),
                &self.format,
                self.timeout,
            )?;
            if self.cluster != s.cluster
                || self.bucket != s.bucket
                || open_key(&self.credential, grant, self.raw)? != self.key
            {
                return Err(Error::Protocol);
            }
            s
        };
        if node.is_some_and(|id| id != s.node) {
            return Err(Error::Protocol);
        }
        Ok(s)
    }
    fn record_marks(&self, url: &Url, s: &mut Session) {
        let mut p = self.pool.lock().unwrap();
        for (boot, seq) in s.marks.drain() {
            let entry = p.pending.entry(boot).or_insert((url.clone(), s.node, seq));
            entry.2 = entry.2.max(seq)
        }
    }
    fn release(&self, url: &Url, mut s: Session) {
        self.record_marks(url, &mut s);
        self.pool
            .lock()
            .unwrap()
            .idle
            .entry(url.clone())
            .or_default()
            .push(s);
    }
    fn control(&self, op: u16, body: &[u8]) -> Result<Reply> {
        let mut s = self.acquire(&self.seed, None)?;
        let r = s.call(op, random()?, body, &[])?;
        self.release(&self.seed, s);
        r.ok()?;
        Ok(r)
    }
    pub fn ping(&self, nonce: u64) -> Result<()> {
        if self.control(2, &nonce.to_le_bytes())?.body.as_ref() != nonce.to_le_bytes() {
            return Err(Error::Protocol);
        }
        Ok(())
    }
    pub fn space(&self) -> Result<Space> {
        let r = self.control(0x11b, &self.bucket)?;
        let mut d = r.ok()?;
        let out = Space {
            used: d.u64()?,
            total: d.u64()?,
            free: d.u64()?,
            available: d.u64()?,
            quota: d.u64()?,
            limited: d.boolean()?,
        };
        d.done()?;
        Ok(out)
    }
    pub fn scan(&self, after: Option<ObjectId>, limit: u32) -> Result<Page> {
        let page = self.scan_page(after, limit, false)?;
        Ok(Page {
            objects: page.objects.into_iter().map(|(id, n, _)| (id, n)).collect(),
            after: page.after,
        })
    }
    pub fn scan_with_generation(
        &self,
        after: Option<ObjectId>,
        limit: u32,
    ) -> Result<GenerationPage> {
        self.scan_page(after, limit, true)
    }
    fn scan_page(
        &self,
        after: Option<ObjectId>,
        limit: u32,
        generations: bool,
    ) -> Result<GenerationPage> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Range);
        }
        let mut body = self.bucket.to_vec();
        body.resize(80, 0);
        body.push(after.is_some() as u8);
        if let Some(key) = after {
            body.extend(self.address(key)?)
        }
        body.extend(limit.to_le_bytes());
        if generations {
            body.push(1)
        }
        // Concurrent COW cleanup can invalidate a page during collection.
        // Retry only this read, with the original cursor and generation flag.
        let started = Instant::now();
        let mut delay = Duration::from_millis(10);
        let r = loop {
            match self.control(0x117, &body) {
                Err(Error::Status(503)) if started.elapsed() + delay < self.timeout => {
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(Duration::from_secs(1));
                }
                result => break result?,
            }
        };
        let mut d = r.ok()?;
        let count = d.u32()?;
        if count > limit {
            return Err(Error::Protocol);
        }
        let mut objects = vec![];
        let mut previous = after.map(|k| self.address(k)).transpose()?;
        for _ in 0..count {
            let mut id = d.array()?;
            if previous.is_some_and(|p| id <= p) {
                return Err(Error::Protocol);
            }
            previous = Some(id);
            let mut size = d.u64()?;
            let generation = if generations { d.u64()? } else { 0 };
            if let Some(k) = &self.key {
                id = crypto::permute(k, id, true)?;
                size = crypto::plain_len(size)?
            }
            objects.push((id, size, generation))
        }
        let after = if d.boolean()? {
            let id = d.array()?;
            if previous.is_some_and(|p| id < p) || (objects.is_empty() && previous == Some(id)) {
                return Err(Error::Protocol);
            }
            Some(match &self.key {
                Some(k) => crypto::permute(k, id, true)?,
                None => id,
            })
        } else {
            None
        };
        d.done()?;
        Ok(GenerationPage { objects, after })
    }
    pub fn sync(&self) -> Result<()> {
        let targets = self.pool.lock().unwrap().pending.clone();
        for (boot, (url, node, seq)) in targets {
            let mut s = self.acquire(&url, Some(node))?;
            let mut body = self.bucket.to_vec();
            body.extend(boot);
            body.u64(seq);
            let r = s.call(0x119, random()?, &body, &[])?;
            let mut d = r.ok()?;
            if d.array::<16>()? != boot || d.u64()? < seq {
                return Err(Error::Protocol);
            }
            d.done()?;
            self.release(&url, s);
            self.pool
                .lock()
                .unwrap()
                .pending
                .retain(|b, (_, _, n)| *b != boot || *n > seq);
        }
        Ok(())
    }
    fn route(&self, key: &ObjectId) -> Option<Route> {
        self.pool
            .lock()
            .unwrap()
            .routes
            .iter()
            .filter(|r| r.covers(key))
            .max_by_key(|r| r.version)
            .cloned()
    }
    pub fn refresh_owner(&self, id: ObjectId) -> Result<Id16> {
        let key = self.address(id)?;
        let mut body = self.bucket.to_vec();
        body.extend(key);
        let r = self.control(0x10b, &body)?;
        let learned = redirect(&r.body, self.bucket, &key)?;
        self.learn(learned);
        Ok(self.route(&key).ok_or(Error::Protocol)?.owner)
    }
    fn learn(&self, r: Route) {
        let mut p = self.pool.lock().unwrap();
        p.routes.retain(|old| {
            old.version > r.version
                || old.start < r.start
                || match (r.end, old.end) {
                    (None, _) => false,
                    (_, None) => true,
                    (Some(x), Some(y)) => x < y,
                }
        });
        p.routes.push(r);
    }
    fn request(&self, key: ObjectId, op: u16, args: &[u8], upload: &[u8]) -> Result<Reply> {
        let (r, s, url) = self.exchange(key, op, args, upload)?;
        self.release(&url, s);
        Ok(r)
    }
    fn exchange(
        &self,
        key: ObjectId,
        op: u16,
        args: &[u8],
        upload: &[u8],
    ) -> Result<(Reply, Session, Url)> {
        let key = self.address(key)?;
        let mutation = matches!(op, 0x102..=0x106 | 0x108);
        let id = random()?;
        let mut route = self.route(&key);
        let started = Instant::now();
        let mut delay = Duration::from_millis(10);
        let mut uncertain = false;
        loop {
            if started.elapsed() >= self.timeout {
                return Err(if uncertain {
                    Error::Unknown(id)
                } else {
                    Error::Timeout
                });
            }
            let url = route.as_ref().map_or_else(
                || self.seed.clone(),
                |r| {
                    if self.raw.is_none() {
                        return r.endpoint.clone();
                    }
                    let mut url = self.seed.clone();
                    url.set_path("/api/bucket-tunnel");
                    url.query_pairs_mut()
                        .append_pair("node", &hex::encode(r.owner));
                    url
                },
            );
            let mut body = self.bucket.to_vec();
            body.extend(key);
            if let Some(r) = &route {
                body.u64(r.version.2);
                body.u64(r.epoch);
                body.extend(r.runtime)
            } else {
                body.resize(80, 0)
            }
            if mutation {
                body.extend(op.to_le_bytes())
            }
            body.extend(args);
            let attempt = self
                .acquire(&url, route.as_ref().map(|r| r.owner))
                .and_then(|mut s| {
                    let reply = s.call(if mutation { 0x118 } else { op }, id, &body, upload);
                    if reply.is_err() && mutation && !matches!(reply, Err(Error::WireLimit)) {
                        uncertain = true
                    }
                    reply.map(|r| (r, s))
                });
            match attempt {
                Ok((r, s)) if matches!(r.status, 301 | 302) => {
                    self.release(&url, s);
                    let learned = redirect(&r.patch, self.bucket, &key)?;
                    route = if r.status == 302 {
                        Some(learned)
                    } else {
                        self.learn(learned);
                        self.route(&key)
                    };
                    continue;
                }
                Ok((r, s)) if r.status == 503 => self.release(&url, s),
                Ok((r, s)) => {
                    if !(200..300).contains(&r.status) {
                        self.release(&url, s);
                        return Err(Error::Status(r.status));
                    }
                    return Ok((r, s, url));
                }
                Err(Error::Io(_) | Error::Offline | Error::WebSocket(_) | Error::Challenge(_)) => {
                    route = None;
                }
                Err(e) => return Err(if uncertain { Error::Unknown(id) } else { e }),
            }
            std::thread::sleep(delay.min(self.timeout.saturating_sub(started.elapsed())));
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }
}
