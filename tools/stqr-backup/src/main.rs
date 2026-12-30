// SPDX-License-Identifier: GPL-3.0-only
mod backup;
mod config;
mod systemd;
mod transfer;
use anyhow::{bail, Context, Result};
use std::{env, fs, path::PathBuf};
fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let (mut install, mut daemon, mut create_users) = (false, false, false);
    let (mut path, mut restore, mut snapshot, mut target) = (None, None, None, None);
    while let Some(arg) = args.next() {
        let mut value = || args.next().with_context(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--config" => path = Some(PathBuf::from(value()?)),
            "--install" => install = true,
            "--list" => return systemd::list(),
            "--daemon" => daemon = true,
            "--restore" => restore = Some(value()?),
            "--snapshot" => snapshot = Some(value()?),
            "--as" => target = Some(value()?),
            "--create-users" => create_users = true,
            "--help" => {
                println!("stqr-backup --list | --config FILE [--install | --daemon | --restore BUCKET [--snapshot FULL_NAME] [--as NAME] [--create-users]]");
                return Ok(());
            }
            _ => bail!("unknown option {arg}"),
        }
    }
    let file = path.context("--config is required")?.canonicalize()?;
    let c: config::Config = serde_yaml::from_slice(&fs::read(&file)?)?;
    c.validate()?;
    if install as u8 + daemon as u8 + restore.is_some() as u8 > 1
        || restore.is_none() && (snapshot.is_some() || target.is_some() || create_users)
    {
        bail!("conflicting options")
    }
    if install {
        return systemd::install(&file);
    }
    env::set_current_dir(file.parent().unwrap())?;
    // Do not race a restore against updates to the same working mirror.
    let lock = fs::File::open(&file)?;
    if let Some(bucket) = restore {
        lock.try_lock().context("backup running")?;
        return backup::restore(
            &c,
            &bucket,
            snapshot.as_deref(),
            target.as_ref().unwrap_or(&bucket),
            create_users,
        );
    }
    loop {
        let start = std::time::Instant::now();
        let r = match lock.try_lock() {
            Ok(()) => {
                let result = backup::run(&c);
                lock.unlock()?;
                result
            }
            Err(e) => Err(anyhow::anyhow!("configuration busy: {e}")),
        };
        if !daemon {
            return r;
        }
        if let Err(e) = r {
            eprintln!("{e:#}")
        }
        std::thread::sleep(c.interval.saturating_sub(start.elapsed()));
    }
}
