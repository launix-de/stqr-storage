// SPDX-License-Identifier: GPL-3.0-only
#![cfg(unix)]
use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn user_unit_round_trip() {
    let root = std::env::temp_dir().join(format!("stqr-install-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let file = root.join("my backup.yaml");
    fs::write(&file, include_str!("../example.yaml")).unwrap();
    let ctl = root.join("systemctl");
    fs::write(
        &ctl,
        "#!/bin/sh\necho \"$@\" >> \"$XDG_CONFIG_HOME/calls\"\n",
    )
    .unwrap();
    fs::set_permissions(&ctl, fs::Permissions::from_mode(0o700)).unwrap();
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_stqr-backup"))
            .env("XDG_CONFIG_HOME", &root)
            .env("PATH", &root)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{:?}", out);
        String::from_utf8(out.stdout).unwrap()
    };
    run(&["--config", file.to_str().unwrap(), "--install"]);
    let listing = run(&["--list"]);
    let (service, path) = listing.trim().split_once('\t').unwrap();
    assert_eq!(path, file.canonicalize().unwrap().to_str().unwrap());
    let unit = fs::read_to_string(root.join("systemd/user").join(service)).unwrap();
    assert!(unit.contains(&format!("--config \"{path}\" --daemon")));
    assert_eq!(
        fs::read_to_string(root.join("calls")).unwrap(),
        format!("--user daemon-reload\n--user enable {service}\n--user restart {service}\n")
    );
    fs::remove_dir_all(&root).unwrap();
}
