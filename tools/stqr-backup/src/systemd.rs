// SPDX-License-Identifier: GPL-3.0-only
use anyhow::{ensure, Context, Result};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};
fn directory() -> Result<PathBuf> {
    let home = match env::var_os("XDG_CONFIG_HOME") {
        Some(p) => PathBuf::from(p),
        None => PathBuf::from(env::var_os("HOME").context("HOME missing")?).join(".config"),
    };
    Ok(home.join("systemd/user"))
}
fn quote(path: &Path) -> Result<String> {
    let path = path.to_str().context("non UTF-8 path")?;
    ensure!(!path.contains(char::is_control), "invalid path");
    Ok(format!(
        "\"{}\"",
        path.replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace('$', "$$")
    ))
}
pub fn install(path: &Path) -> Result<()> {
    let dir = directory()?;
    fs::create_dir_all(&dir)?;
    let unit = format!(
        "stqr-backup-{}.service",
        hex::encode(&openssl::sha::sha256(path.as_os_str().as_encoded_bytes())[..8])
    );
    let cfg = quote(path)?;
    let exe = quote(&env::current_exe()?)?;
    let content=format!("# Config: {}\n[Unit]\nDescription=STQR pull backup\n[Service]\nExecStart={exe} --config {cfg} --daemon\nRestart=on-failure\nRestartSec=30\nUMask=0077\n[Install]\nWantedBy=default.target\n",path.display());
    fs::write(dir.join(&unit), content)?;
    for args in [
        vec!["daemon-reload"],
        vec!["enable", &unit],
        vec!["restart", &unit],
    ] {
        ensure!(
            Command::new("systemctl")
                .arg("--user")
                .args(args)
                .status()?
                .success(),
            "systemctl --user failed"
        );
    }
    Ok(())
}
pub fn list() -> Result<()> {
    let dir = directory()?;
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let file = entry?;
        let unit = file.file_name();
        let name = unit.to_string_lossy();
        if name.starts_with("stqr-backup-") && name.ends_with(".service") {
            let content = fs::read_to_string(file.path())?;
            if let Some(cfg) = content.lines().find_map(|s| s.strip_prefix("# Config: ")) {
                println!("{name}\t{cfg}")
            }
        }
    }
    Ok(())
}
