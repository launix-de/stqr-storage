// SPDX-License-Identifier: GPL-3.0-only
use crate::{config::Config, transfer};
use anyhow::{bail, ensure, Context, Result};
use openssl::{rand::rand_bytes, sha::sha256};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
use stqr::{account::Account, Client, Error, Id16};

#[derive(Serialize, Deserialize, PartialEq, Clone)]
struct Grant {
    user_id: String,
    name: String,
    public: String,
    permissions: u32,
    #[serde(default)]
    packed_key: String,
}
#[derive(Serialize, Deserialize, Clone)]
struct Bucket {
    id: String,
    name: String,
    format: String,
    generation: u64,
    encrypted: bool,
    private: bool,
    #[serde(default)]
    grants: Vec<Grant>,
}
fn id(s: &str) -> Result<Id16> {
    hex::decode(s)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid id"))
}
fn random() -> Result<Id16> {
    let mut r = [0; 16];
    rand_bytes(&mut r)?;
    Ok(r)
}
fn catalog(account: &Account) -> Result<Vec<Bucket>> {
    let mut all = vec![];
    let mut after = String::new();
    loop {
        let page: Vec<Bucket> = serde_json::from_slice(&account.visible_buckets(&after)?)?;
        if page.is_empty() {
            break;
        }
        for item in page {
            ensure!(item.id > after, "invalid bucket order");
            after = item.id.clone();
            all.push(item);
        }
    }
    Ok(all)
}
fn export(src: &Account, b: &Bucket) -> Result<Bucket> {
    let mut rows: Vec<Bucket> = serde_json::from_slice(&src.export_grants(id(&b.id)?)?)?;
    let current = rows.pop().context("lost source grant")?;
    ensure!(
        current.id == b.id
            && current.name == b.name
            && current.encrypted == b.encrypted
            && current.format == b.format
            && !current.grants.is_empty(),
        "source changed"
    );
    Ok(current)
}

#[derive(Serialize, Deserialize, Clone)]
struct Snapshot {
    group: String,
    time: u64,
    name: String,
    id: String,
    source: Bucket,
}
#[derive(Serialize, Deserialize)]
struct State {
    target: String,
    source: Bucket,
    complete: bool,
    snapshots: Vec<Snapshot>,
    creating: bool,
    pending: Option<Snapshot>,
}
struct Archive {
    user: String,
    account: Account,
    meta: Client,
}
impl Archive {
    fn open(c: &Config, create: bool) -> Result<Self> {
        let user = c.destination.username.clone();
        let account = c.destination.login()?;
        let name = format!("{user}-@metadata");
        let mid = match catalog(&account)?.into_iter().find(|b| b.name == name) {
            Some(b) => {
                ensure!(b.private && !b.encrypted, "metadata must be private");
                id(&b.id)?
            }
            None if create => account.create_bucket(&name, false, true)?,
            _ => bail!("backup catalog missing"),
        };
        let meta = account.raw(mid, "stqr-backup", false)?;
        Ok(Self {
            user,
            account,
            meta,
        })
    }
    fn load(&self, name: &str) -> Result<Option<State>> {
        match self.meta.get(sha256(name.as_bytes())) {
            Ok(obj) => Ok(Some(serde_json::from_slice(&obj.data)?)),
            Err(Error::Status(404)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    fn save(&self, name: &str, state: &State) -> Result<()> {
        self.meta.put(
            sha256(name.as_bytes()),
            &serde_json::to_vec(state)?,
            Default::default(),
        )?;
        self.meta.sync()?;
        Ok(())
    }
    fn mirror(&self, c: &Config, src: &Account, b: &Bucket, cut: &Bucket) -> Result<()> {
        let name = format!("{}-{}", self.user, b.name);
        ensure!(b.name != "@metadata", "reserved metadata name");
        let mut state = match self.load(&name)? {
            Some(s) => s,
            None => {
                let target = random()?;
                let s = State {
                    target: hex::encode(target),
                    source: b.clone(),
                    complete: false,
                    snapshots: vec![],
                    creating: true,
                    pending: None,
                };
                self.save(&name, &s)?;
                s
            }
        };
        ensure!(
            state.source.id == b.id && state.source.encrypted == b.encrypted,
            "source identity changed for {name}"
        );
        let target = id(&state.target)?;
        // Persist operation IDs before sending metadata mutations. A lost
        // reply can then be replayed before changing the mirror again.
        if state.creating {
            self.account
                .create_bucket_with_id(target, &name, b.encrypted, true)?;
            state.creating = false;
        }
        if state.pending.is_some() {
            self.finish_snapshot(&name, &mut state)?;
        }
        let since = if state.complete && state.source.generation < cut.generation {
            state.source.generation
        } else {
            0
        };
        state.complete = false;
        self.save(&name, &state)?;
        if !b.format.is_empty() {
            let reader = src.raw(id(&cut.id)?, &b.format, b.encrypted)?;
            let writer = self.account.raw(target, &b.format, b.encrypted)?;
            transfer::copy(&reader, &writer, since, c.parallel)?;
        }
        state.source = b.clone();
        state.source.generation = cut.generation;
        state.complete = true;
        self.save(&name, &state)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        for group in &c.snapshots {
            if !group.buckets.matches(&b.name) {
                continue;
            }
            let matches = |v: &&Snapshot| v.group == group.name;
            if state
                .snapshots
                .iter()
                .rev()
                .find(matches)
                .is_none_or(|v| now.saturating_sub(v.time) >= group.interval.as_secs())
            {
                let sid = random()?;
                let snapshot = format!("{name}@{}-{now}", group.name);
                state.pending = Some(Snapshot {
                    group: group.name.clone(),
                    time: now,
                    name: snapshot,
                    id: hex::encode(sid),
                    source: state.source.clone(),
                });
                self.save(&name, &state)?;
                self.finish_snapshot(&name, &mut state)?;
            }
            while state.snapshots.iter().filter(matches).count() > group.keep {
                let i = state
                    .snapshots
                    .iter()
                    .position(|v| v.group == group.name)
                    .unwrap();
                let old = &state.snapshots[i];
                if catalog(&self.account)?.iter().any(|b| b.id == old.id) {
                    self.account.delete_bucket(id(&old.id)?)?;
                }
                state.snapshots.remove(i);
                self.save(&name, &state)?;
            }
        }
        eprintln!("saved {name} at generation {}", cut.generation);
        Ok(())
    }
    fn finish_snapshot(&self, name: &str, state: &mut State) -> Result<()> {
        let pending = state.pending.take().context("missing pending snapshot")?;
        self.account
            .clone_bucket(id(&state.target)?, id(&pending.id)?, &pending.name)?;
        state.snapshots.push(pending);
        self.save(name, state)
    }
    fn pull(&self, c: &Config, src: &Account, b: &Bucket) -> Result<()> {
        let before = export(src, b)?;
        let temp = random()?;
        let temp_name = format!("{}-@pull-{}", c.source.username, hex::encode(temp));
        src.clone_bucket(id(&b.id)?, temp, &temp_name)?;
        let result = (|| {
            let cut = serde_json::from_slice::<Vec<Bucket>>(&src.export_grants(temp)?)?
                .into_iter()
                .find(|row| row.id == hex::encode(temp))
                .context("missing COW cut")?;
            let current = export(src, b)?;
            ensure!(
                cut.private
                    && cut.format == b.format
                    && cut.encrypted == b.encrypted
                    && cut.generation > 0
                    && before.grants == current.grants,
                "grant or format changed across COW"
            );
            self.mirror(c, src, &current, &cut)
        })();
        let cleanup = src.delete_bucket(temp).context("drop source COW");
        result.and(cleanup)
    }
}
pub fn run(c: &Config) -> Result<()> {
    let src = c.source.login()?;
    let archive = Archive::open(c, true)?;
    let mut failed = false;
    for bucket in catalog(&src)? {
        // Reserved private source names include the exact creation receipt ID.
        // The server also verifies ownership and the receipt before deletion.
        if bucket.private && bucket.name == format!("{}-@pull-{}", c.source.username, bucket.id) {
            src.delete_bucket(id(&bucket.id)?)?;
            continue;
        }
        if !c.buckets.matches(&bucket.name) {
            continue;
        }
        if let Err(e) = archive.pull(c, &src, &bucket) {
            eprintln!("backup {:?}: {e:#}", bucket.name);
            failed = true;
        }
    }
    ensure!(!failed, "one or more backups failed");
    Ok(())
}

pub fn restore(
    c: &Config,
    bucket: &str,
    snapshot: Option<&str>,
    name: &str,
    create_users: bool,
) -> Result<()> {
    let archive = Archive::open(c, false)?;
    let state = archive
        .load(&format!("{}-{bucket}", archive.user))?
        .context("no such backup")?;
    let (source, stored) = if let Some(snapshot) = snapshot {
        let row = state
            .snapshots
            .iter()
            .find(|s| s.name == snapshot)
            .context("no such snapshot")?;
        (&row.source, &row.id)
    } else {
        ensure!(state.complete, "unfinished mirror");
        (&state.source, &state.target)
    };
    let dst = c
        .recovery
        .as_ref()
        .context("recovery endpoint missing")?
        .login()?;
    let mut grants = vec![];
    for grant in &source.grants {
        let uid = match dst.public_account(&grant.name) {
            Ok(json) => {
                let target: Grant = serde_json::from_slice(&json)?;
                ensure!(
                    !grant.public.is_empty() && target.public == grant.public,
                    "credential mismatch for {}",
                    grant.name
                );
                id(&target.user_id)?
            }
            Err(Error::Status(404)) if create_users => {
                dst.create_recovery_user(&grant.name, &grant.public)?
            }
            Err(e) => return Err(e).with_context(|| format!("lookup {}", grant.name)),
        };
        grants.push((uid, grant))
    }
    let target = dst.create_bucket(name, source.encrypted, false)?;
    if !source.format.is_empty() {
        let from = archive
            .account
            .raw(id(stored)?, &source.format, source.encrypted)?;
        let to = dst.raw(target, &source.format, source.encrypted)?;
        transfer::copy(&from, &to, 0, c.parallel)?;
    }
    for (uid, g) in grants {
        dst.grant(target, uid, g.permissions, &g.packed_key)?
    }
    eprintln!("restored {name} ({})", hex::encode(target));
    Ok(())
}
