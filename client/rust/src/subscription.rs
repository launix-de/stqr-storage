// SPDX-License-Identifier: GPL-3.0-only
use super::*;

pub struct Subscription<'a> {
    client: &'a Client,
    session: Session,
    url: Url,
    key: ObjectId,
    id: Id16,
    cursor: u64,
    range: Option<(u64, u64)>,
    active: bool,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    Replace(Vec<u8>),
    Deleted,
    Invalidated,
}

impl Client {
    pub fn subscribe(
        &self,
        key: ObjectId,
        range: Option<(u64, u64)>,
    ) -> Result<(Object, Subscription<'_>)> {
        self.watch(key, range, 0x110)
    }
    pub fn invalidate(
        &self,
        key: ObjectId,
        range: Option<(u64, u64)>,
    ) -> Result<(Object, Subscription<'_>)> {
        self.watch(key, range, 0x123)
    }
    fn watch(
        &self,
        key: ObjectId,
        range: Option<(u64, u64)>,
        op: u16,
    ) -> Result<(Object, Subscription<'_>)> {
        if let Some((off, len)) = range {
            off.checked_add(len).ok_or(Error::Range)?;
        }
        let id = random()?;
        let mut body = id.to_vec();
        let wire_range = range.filter(|_| !self.encrypted());
        body.push(wire_range.is_some() as u8);
        let (off, len) = wire_range.unwrap_or_default();
        body.u64(off);
        body.u64(len);
        body.push(0);
        let (r, mut session, url) = self.exchange(key, op, &body, &[])?;
        self.record_marks(&url, &mut session);
        let mut d = Read(&r.body);
        if d.array::<16>()? != id {
            return Err(Error::Protocol);
        }
        let cursor = d.u64()?;
        if cursor == 0 {
            return Err(Error::Protocol);
        }
        let mut info = d.info()?;
        let n = wire_range.map_or(info.length, |(a, n)| n.min(info.length.saturating_sub(a)));
        let mut data = d.data(r.stream, n)?;
        if let Some(k) = &self.key {
            data = crypto::decrypt(k, &key, 0, &data)?;
            info.length = data.len() as u64;
            data = window(data, range);
        }
        let mut sub = Subscription {
            client: self,
            session,
            url,
            key,
            id,
            cursor,
            range,
            active: true,
        };
        sub.ack()?;
        Ok((Object { info, data }, sub))
    }
}
fn window(mut data: Vec<u8>, range: Option<(u64, u64)>) -> Vec<u8> {
    if let Some((at, n)) = range {
        let end = (at + n).min(data.len() as u64);
        data.drain(..at.min(data.len() as u64) as usize);
        data.truncate(end.saturating_sub(at) as usize);
    }
    data
}
impl Subscription<'_> {
    pub fn cursor(&self) -> u64 {
        self.cursor
    }
    fn ack(&mut self) -> Result<()> {
        let mut b = self.id.to_vec();
        b.u64(self.cursor);
        self.session.send(0, 0x114, random()?, &b)
    }
    pub fn next_change(&mut self) -> Result<Change> {
        if !self.active {
            return Err(Error::Resync);
        }
        self.active = false;
        while self.session.events.is_empty() {
            if self.session.receive()?.is_some() {
                return Err(Error::Resync);
            }
            self.client.record_marks(&self.url, &mut self.session);
        }
        let (op, body) = self.session.events.pop_front().unwrap();
        let mut d = Read(&body);
        if op != 0x112
            || d.array::<16>()? != self.id
            || Some(d.u64()?) != self.cursor.checked_add(1)
            || d.u32()? != 0
            || d.u32()? != 1
        {
            return Err(Error::Resync);
        }
        let change = d.byte()?;
        let off = d.u64()?;
        let total = d.u64()?;
        if d.byte()? != 0 {
            return Err(Error::Resync);
        }
        let size = d.u64()?;
        let data = d.blob()?;
        d.done()?;
        if size != data.len() as u64 {
            return Err(Error::Resync);
        }
        self.cursor += 1;
        let result = match change {
            0 => {
                let output = if let Some(k) = &self.client.key {
                    if off != 0 || size != total {
                        return Err(Error::Resync);
                    }
                    window(crypto::decrypt(k, &self.key, 0, data)?, self.range)
                } else {
                    let (start, len) = self.range.unwrap_or((0, total));
                    if off != start || size != len.min(total.saturating_sub(start)) {
                        return Err(Error::Resync);
                    }
                    data.to_vec()
                };
                Change::Replace(output)
            }
            4 if data.is_empty() => Change::Deleted,
            6 if data.is_empty() => return Ok(Change::Invalidated),
            _ => return Err(Error::Resync),
        };
        self.ack()?;
        self.active = true;
        Ok(result)
    }
    pub fn unsubscribe(mut self) -> Result<()> {
        if self.active {
            self.session.call(0x111, random()?, &self.id, &[])?.ok()?;
        }
        Ok(())
    }
}
