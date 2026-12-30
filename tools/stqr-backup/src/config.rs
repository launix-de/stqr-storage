// SPDX-License-Identifier: GPL-3.0-only
use anyhow::{ensure, Result};
use regex::RegexSet;
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};
use stqr::account::Account;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub endpoint: String,
    pub username: String,
    pub password_file: PathBuf,
}
impl Endpoint {
    pub fn login(&self) -> Result<Account> {
        let password = std::fs::read_to_string(&self.password_file)?;
        Ok(Account::login(
            &self.endpoint,
            &self.username,
            password.trim_end_matches(['\r', '\n']),
            Duration::from_secs(120),
        )?)
    }
}
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Filter {
    #[serde(deserialize_with = "patterns")]
    include: RegexSet,
    #[serde(deserialize_with = "patterns")]
    exclude: RegexSet,
}
fn patterns<'de, D: serde::Deserializer<'de>>(d: D) -> Result<RegexSet, D::Error> {
    RegexSet::new(Vec::<String>::deserialize(d)?).map_err(serde::de::Error::custom)
}
impl Filter {
    pub fn matches(&self, name: &str) -> bool {
        (self.include.is_empty() || self.include.is_match(name)) && !self.exclude.is_match(name)
    }
}
fn duration<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let v =
        humantime::parse_duration(&String::deserialize(d)?).map_err(serde::de::Error::custom)?;
    if v.as_secs() == 0 {
        return Err(serde::de::Error::custom("minimum interval 1s"));
    }
    Ok(v)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub name: String,
    #[serde(deserialize_with = "duration")]
    pub interval: Duration,
    pub keep: usize,
    #[serde(default)]
    pub buckets: Filter,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub source: Endpoint,
    pub destination: Endpoint,
    pub recovery: Option<Endpoint>,
    #[serde(default)]
    pub buckets: Filter,
    #[serde(deserialize_with = "duration")]
    pub interval: Duration,
    pub parallel: usize,
    #[serde(default)]
    pub snapshots: Vec<Group>,
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.parallel > 0 && self.parallel <= 1024,
            "invalid worker count"
        );
        let mut names = std::collections::HashSet::new();
        for g in &self.snapshots {
            ensure!(
                !g.name.is_empty()
                    && g.name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    && names.insert(&g.name)
                    && g.keep > 0
                    && g.interval >= self.interval,
                "invalid snapshot group {}",
                g.name
            );
        }
        Ok(())
    }
}

#[test]
fn sample_selects_mirrors_and_independent_histories() {
    let cfg: Config = serde_yaml::from_str(include_str!("../example.yaml")).unwrap();
    cfg.validate().unwrap();
    assert!(cfg.buckets.matches("rootfs-linux"));
    assert!(!cfg.buckets.matches("user-me@old"));
    assert!(cfg
        .snapshots
        .iter()
        .all(|g| !g.buckets.matches("rootfs-linux")));
    assert!(cfg.snapshots[0].buckets.matches("prod"));
    assert!(!cfg.snapshots[0].buckets.matches("user-me"));
    assert!(cfg.snapshots[1].buckets.matches("user-me"));
    assert!(!cfg.snapshots[1].buckets.matches("user-me-cache"));
}
