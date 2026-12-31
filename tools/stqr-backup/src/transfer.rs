// SPDX-License-Identifier: GPL-3.0-only
use anyhow::{ensure, Result};
use std::sync::{mpsc::sync_channel, Mutex};
use stqr::{Client, ObjectId};

type Row = (ObjectId, u64, u64);
struct Pages<'a> {
    client: &'a Client,
    generations: bool,
    rows: std::vec::IntoIter<Row>,
    cursor: Option<Option<ObjectId>>,
}
impl<'a> Pages<'a> {
    fn new(client: &'a Client, generations: bool) -> Self {
        Self {
            client,
            generations,
            rows: Default::default(),
            cursor: Some(None),
        }
    }
    fn next(&mut self) -> Result<Option<Row>> {
        loop {
            if let Some(row) = self.rows.next() {
                return Ok(Some(row));
            }
            let Some(after) = self.cursor.take() else {
                return Ok(None);
            };
            let (rows, next) = if self.generations {
                let p = self.client.scan_with_generation(after, 1000)?;
                (p.objects, p.after)
            } else {
                let p = self.client.scan(after, 1000)?;
                (
                    p.objects.into_iter().map(|(k, n)| (k, n, 0)).collect(),
                    p.after,
                )
            };
            self.cursor = next.map(Some);
            self.rows = rows.into_iter();
        }
    }
}

// Both cursors use storage IDs. The source is frozen. Only mutate target
// keys already consumed by the merge, so no worker can invalidate its suffix.
pub fn copy(src: &Client, dst: &Client, since: u64, parallel: usize) -> Result<()> {
    let (send, recv) = sync_channel::<(ObjectId, Option<u64>)>(parallel * 2);
    let recv = std::sync::Arc::new(Mutex::new(recv));
    let (mut scanned, mut copied, mut bytes, mut deleted) = (0u64, 0u64, 0u64, 0u64);
    std::thread::scope(|scope| -> Result<()> {
        let mut jobs = Vec::new();
        for _ in 0..parallel {
            let recv = recv.clone();
            jobs.push(scope.spawn(move || -> Result<()> {
                loop {
                    let Ok((id, length)) = recv.lock().unwrap().recv() else {
                        break;
                    };
                    if let Some(length) = length {
                        let obj = src.get(id)?;
                        ensure!(obj.data.len() as u64 == length, "snapshot length mismatch");
                        dst.put(id, &obj.data, Default::default())?;
                    } else {
                        dst.delete(id, Default::default())?
                    }
                }
                Ok(())
            }));
        }
        drop(recv);
        let mut merge = || -> Result<()> {
            let mut a = Pages::new(src, true);
            let mut b = Pages::new(dst, false);
            let (mut x, mut y) = (a.next()?, b.next()?);
            while x.is_some() || y.is_some() {
                if let Some((id, _, _)) = y {
                    if x.is_none_or(|v| id < v.0) {
                        send.send((id, None))?;
                        deleted += 1;
                        y = b.next()?;
                        continue;
                    }
                }
                let (id, n, g) = x.unwrap();
                scanned += 1;
                if y.is_none_or(|row| row.0 != id || row.1 != n) || g >= since {
                    send.send((id, Some(n)))?;
                    copied += 1;
                    bytes += n;
                }
                if y.is_some_and(|row| row.0 == id) {
                    y = b.next()?
                }
                x = a.next()?;
            }
            Ok(())
        };
        let merged = merge();
        drop(send);
        for job in jobs {
            job.join().unwrap()?
        }
        merged
    })?;
    let start = std::time::Instant::now();
    dst.sync()?;
    eprintln!(
        "transfer scanned={scanned} copied={copied} bytes={bytes} deleted={deleted} sync_ms={:.3}",
        start.elapsed().as_secs_f64() * 1000.0
    );
    Ok(())
}
