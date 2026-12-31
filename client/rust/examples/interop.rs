// SPDX-License-Identifier: GPL-3.0-only
//! Run through TestRustProtocol with disposable credentials and buckets only.
use std::{env, time::Duration};
use stqr::{Change, Client, Error, Precondition, Result, Scope};
fn main() -> Result<()> {
    let param = |name| env::var(name).unwrap();
    let c = Client::connect(
        &param("URL"),
        &param("USER_NAME"),
        &param("PASSWORD"),
        &param("BUCKET"),
        "fs",
        Duration::from_secs(8),
    )?;
    let mut id = [0; 32];
    id[0] = 16;
    let pre = Precondition::default();
    let mode = param("MODE");
    println!("connected {mode}");
    c.ping(0x1234)?;
    if mode == "split" {
        let mut other = id;
        other[0] = 144;
        c.put(id, b"owner A", pre)?;
        c.put(other, b"owner B", pre)?;
        assert_ne!(c.refresh_owner(id)?, c.refresh_owner(other)?);
        c.sync()?;
        return Ok(());
    }
    if mode == "gateway" {
        let account = stqr::account::Account::login(
            &param("URL"),
            &param("USER_NAME"),
            &param("PASSWORD"),
            Duration::from_secs(8),
        )?;
        let raw = account.raw(c.bucket_id(), "fs", false)?;
        let mut other = id;
        other[0] = 144;
        assert_eq!(raw.get(id)?.data, b"owner A");
        assert_eq!(raw.get(other)?.data, b"owner B");
        assert_eq!(raw.scan_with_generation(None, 10)?.objects.len(), 2);
        return Ok(());
    }
    if mode == "retry" {
        let (_, at) = c.append(id, b"once", pre)?;
        assert_eq!(at, 0);
        assert_eq!(c.get(id)?.data, b"once");
        c.sync()?;
        return Ok(());
    }
    assert_eq!(c.encrypted(), mode == "encrypted");
    c.space()?;
    let absent = Precondition {
        absent: true,
        ..pre
    };
    assert!(matches!(
        c.cas(id, Scope::Range(2), b"x", b"y", pre),
        Err(Error::Status(412))
    ));
    c.cas(id, Scope::Range(2), &[0], b"y", pre)?;
    assert_eq!(c.get(id)?.data, b"\0\0y");
    c.delete(id, pre)?;
    if !c.encrypted() {
        for size in [(1 << 20) - 1, 1 << 20, (1 << 20) + 1] {
            let payload = vec![size as u8; size];
            c.put(id, &payload, pre)?;
            assert_eq!(c.get(id)?.data, payload);
        }
        c.delete(id, pre)?;
    }
    c.put(id, b"", absent)?;
    assert_eq!(c.get(id)?.data, b"");
    assert!(matches!(c.put(id, b"bad", absent), Err(Error::Status(412))));
    let mut bytes = vec![42; 2 * 1024 * 1024];
    c.put(
        id,
        &bytes,
        Precondition {
            length: Some(0),
            ..pre
        },
    )?;
    assert_eq!(c.get(id)?.data, bytes);
    let large = vec![19; 1024 * 1024 + 5];
    c.put_range(id, 4090, &large, pre)?;
    bytes[4090..4090 + large.len()].copy_from_slice(&large);
    c.put_range(id, 4094, b"test", pre)?;
    assert_eq!(c.get_range(id, 4094, 4)?.data, b"test");
    c.cas(id, Scope::Range(4094), b"test", b"done", pre)?;
    assert!(matches!(
        c.cas(id, Scope::Range(4094), b"oops", b"fail", pre),
        Err(Error::Status(412))
    ));
    bytes[4094..4098].copy_from_slice(b"done");
    assert_eq!(c.get(id)?.data, bytes);
    assert_eq!(c.append(id, b"hi", pre)?.1, bytes.len() as u64);
    c.truncate(id, 3, pre)?;
    c.cas(id, Scope::Object, &[42; 3], b"hello", pre)?;
    assert_eq!(c.stat(id)?.length, 5);
    let page = c.scan(None, 10)?;
    assert!(page.objects.contains(&(id, 5)));
    let (snapshot, mut sub) = c.subscribe(id, Some((1, 3)))?;
    assert_eq!(snapshot.data, b"ell");
    let (snapshot, mut invalid) = c.invalidate(id, None)?;
    assert_eq!(snapshot.data, b"hello");
    c.put(id, b"world", pre)?;
    assert_eq!(sub.next_change()?, Change::Replace(b"orl".to_vec()));
    assert_eq!(invalid.next_change()?, Change::Invalidated);
    sub.unsubscribe()?;
    c.delete(id, pre)?;
    assert!(matches!(c.get(id), Err(Error::Status(404))));
    c.put(id, b"Rust to Go", pre)?;
    c.sync()?;
    Ok(())
}
