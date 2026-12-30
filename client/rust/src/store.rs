// SPDX-License-Identifier: GPL-3.0-only
use super::*;
use crypto::{decrypt, encrypt, plain_len, wire_len, BLOCK, FRAME};
use wire::CHUNK;

#[derive(Clone, Copy, Debug, Default)]
pub struct Precondition<'a> {
    pub length: Option<u64>,
    pub absent: bool,
    pub compare: Option<(u64, &'a [u8])>,
}
impl Precondition<'_> {
    fn encode(self, b: &mut Vec<u8>) {
        b.push(self.length.is_some() as u8);
        if let Some(n) = self.length {
            b.u64(n)
        }
        b.push(self.absent as u8);
        b.push(self.compare.is_some() as u8);
        if let Some((at, data)) = self.compare {
            b.u64(at);
            b.blob(data)
        }
    }
    fn lengths(self) -> Result<Self> {
        Ok(Self {
            length: self.length.map(wire_len).transpose()?,
            ..self
        })
    }
    fn check(self, data: &[u8]) -> Result<()> {
        if self.absent || self.length.is_some_and(|n| n != data.len() as u64) {
            return Err(Error::Status(412));
        }
        if let Some((at, expected)) = self.compare {
            let pos = usize::try_from(at).map_err(|_| Error::Range)?;
            if data.get(pos..pos.checked_add(expected.len()).ok_or(Error::Range)?) != Some(expected)
            {
                return Err(Error::Status(412));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Range(u64),
    Object,
}
fn extend(data: &mut Vec<u8>, n: u64) -> Result<()> {
    let len: usize = n.try_into().map_err(|_| Error::Range)?;
    data.try_reserve(len.saturating_sub(data.len()))
        .map_err(|_| Error::Range)?;
    data.resize(len, 0);
    Ok(())
}
impl Client {
    fn read_raw(
        &self,
        id: ObjectId,
        range: Option<(u64, u64)>,
        condition: Option<Precondition<'_>>,
    ) -> Result<Object> {
        let mut args = vec![];
        if let Some((off, len)) = range {
            off.checked_add(len).ok_or(Error::Range)?;
            args.u64(off);
            args.u64(len);
        }
        args.push(condition.is_some() as u8);
        if let Some(pre) = condition {
            if pre.absent {
                return Err(Error::Range);
            }
            args.push(pre.length.is_some() as u8);
            if let Some(n) = pre.length {
                args.u64(n)
            }
            let (off, data) = pre.compare.unwrap_or((0, &[]));
            args.u64(off);
            args.blob(data);
        }
        let r = self.request(id, if range.is_some() { 0x101 } else { 0x100 }, &args, &[])?;
        let mut d = Read(&r.body);
        let info = d.info()?;
        let mut len = info.length;
        if let Some((off, n)) = range {
            len = n.min(info.length.saturating_sub(off));
            if (d.u64()?, d.u64()?, d.u64()?) != (off, len, info.length) {
                return Err(Error::Protocol);
            }
        }
        Ok(Object {
            info,
            data: d.data(r.stream, len)?,
        })
    }
    pub fn get(&self, id: ObjectId) -> Result<Object> {
        self.read(id, None, None)
    }
    pub fn get_range(&self, id: ObjectId, off: u64, len: u64) -> Result<Object> {
        self.read(id, Some((off, len)), None)
    }
    pub fn read(
        &self,
        id: ObjectId,
        range: Option<(u64, u64)>,
        condition: Option<Precondition<'_>>,
    ) -> Result<Object> {
        let Some(key) = &self.key else {
            return self.read_raw(id, range, condition);
        };
        let mut first = 0;
        let request = if let Some((off, n)) = range {
            let end = off.checked_add(n).ok_or(Error::Range)?;
            if condition.is_some() {
                None
            } else {
                first = off / BLOCK;
                let start = first.checked_mul(FRAME).ok_or(Error::Range)?;
                let stop = end
                    .div_ceil(BLOCK)
                    .max(first + 1)
                    .checked_mul(FRAME)
                    .ok_or(Error::Range)?;
                Some((start, stop - start))
            }
        } else {
            None
        };
        let mut obj = self.read_raw(id, request, None)?;
        obj.info.length = plain_len(obj.info.length)?;
        if !obj.data.is_empty() {
            obj.data = decrypt(key, &id, first, &obj.data)?
        }
        if let Some(pre) = condition {
            pre.check(&obj.data)?;
        }
        if let Some((off, n)) = range {
            let skip = off - first * BLOCK;
            obj.data = obj
                .data
                .get(skip.try_into().map_err(|_| Error::Range)?..)
                .unwrap_or_default()
                .to_vec();
            obj.data.truncate(n.try_into().unwrap_or(usize::MAX));
        }
        Ok(obj)
    }
    fn raw_stat(&self, id: ObjectId) -> Result<Info> {
        let r = self.request(id, 0x107, &[], &[])?;
        let mut d = Read(&r.body);
        let info = d.info()?;
        d.done()?;
        Ok(info)
    }
    pub fn stat(&self, id: ObjectId) -> Result<Info> {
        let mut info = self.raw_stat(id)?;
        if self.encrypted() {
            info.length = plain_len(info.length)?
        }
        Ok(info)
    }
    fn write(
        &self,
        id: ObjectId,
        op: u16,
        offset: u64,
        data: &[u8],
        pre: Precondition<'_>,
    ) -> Result<(Info, u64)> {
        let mut args = vec![];
        if op == 0x103 {
            offset.checked_add(data.len() as u64).ok_or(Error::Range)?;
            args.u64(offset)
        }
        pre.encode(&mut args);
        let stream = data.len() > CHUNK;
        args.push(if stream { 2 } else { 0 });
        args.u64(data.len() as u64);
        args.blob(if stream { &[] } else { data });
        let r = self.request(id, op, &args, if stream { data } else { &[] })?;
        let mut d = Read(&r.body);
        let info = d.info()?;
        if op == 0x103 && (d.u64()?, d.u64()?, d.u64()?) != (offset, data.len() as u64, info.length)
        {
            return Err(Error::Protocol);
        }
        let start = if op == 0x104 { d.u64()? } else { offset };
        d.done()?;
        Ok((info, start))
    }
    pub fn put(&self, id: ObjectId, data: &[u8], pre: Precondition<'_>) -> Result<Info> {
        let Some(k) = &self.key else {
            return Ok(self.write(id, 0x102, 0, data, pre)?.0);
        };
        let raw = encrypt(k, &id, 0, data)?;
        let mut info = if pre.compare.is_some() {
            let old = self.read_raw(id, None, None)?;
            pre.check(&decrypt(k, &id, 0, &old.data)?)?;
            self.raw_cas(id, Scope::Object, &old.data, &raw, Precondition::default())?
        } else {
            self.write(id, 0x102, 0, &raw, pre.lengths()?)?.0
        };
        info.length = plain_len(info.length)?;
        Ok(info)
    }
    pub fn put_range(
        &self,
        id: ObjectId,
        off: u64,
        data: &[u8],
        pre: Precondition<'_>,
    ) -> Result<Info> {
        if !self.encrypted() {
            return Ok(self.write(id, 0x103, off, data, pre)?.0);
        }
        Ok(self.edit(id, Some(off), data, None, pre)?.0)
    }
    pub fn append(&self, id: ObjectId, data: &[u8], pre: Precondition<'_>) -> Result<(Info, u64)> {
        if !self.encrypted() {
            return self.write(id, 0x104, 0, data, pre);
        }
        self.edit(id, None, data, None, pre)
    }
    fn raw_cas(
        &self,
        id: ObjectId,
        scope: Scope,
        old: &[u8],
        new: &[u8],
        pre: Precondition<'_>,
    ) -> Result<Info> {
        let mut args = vec![(scope == Scope::Object) as u8];
        args.u64(match scope {
            Scope::Range(n) => n,
            Scope::Object => 0,
        });
        pre.encode(&mut args);
        args.blob(old);
        args.blob(new);
        let r = self.request(id, 0x108, &args, &[])?;
        let mut d = Read(&r.body);
        let out = d.info()?;
        d.done()?;
        Ok(out)
    }
    pub fn cas(
        &self,
        id: ObjectId,
        scope: Scope,
        old: &[u8],
        new: &[u8],
        pre: Precondition<'_>,
    ) -> Result<Info> {
        if let Scope::Range(off) = scope {
            if old.len() != new.len() || off.checked_add(old.len() as u64).is_none() {
                return Err(Error::Range);
            }
            if self.encrypted() {
                return Ok(self.edit(id, Some(off), new, Some(old), pre)?.0);
            }
        }
        let Some(k) = &self.key else {
            return self.raw_cas(id, scope, old, new, pre);
        };
        let before = if pre.absent {
            if !old.is_empty() || pre.compare.is_some() || pre.length.is_some() {
                return Err(Error::Status(412));
            }
            vec![]
        } else {
            let current = self.read_raw(id, None, None)?;
            if decrypt(k, &id, 0, &current.data)? != old {
                return Err(Error::Status(412));
            }
            pre.check(old)?;
            current.data
        };
        let mut info = self.raw_cas(
            id,
            scope,
            &before,
            &encrypt(k, &id, 0, new)?,
            Precondition {
                absent: pre.absent,
                ..Default::default()
            },
        )?;
        info.length = plain_len(info.length)?;
        Ok(info)
    }
    // Protect the complete aligned ciphertext with one comparison. A transport
    // retry reuses this precise nonce sequence. Only a definitive 412 permits
    // a fresh snapshot and new encryption.
    fn edit(
        &self,
        id: ObjectId,
        off: Option<u64>,
        data: &[u8],
        expected: Option<&[u8]>,
        pre: Precondition<'_>,
    ) -> Result<(Info, u64)> {
        let k = self.key.as_ref().unwrap();
        let start = Instant::now();
        loop {
            if start.elapsed() >= self.timeout {
                return Err(Error::Timeout);
            }
            let stat = match self.raw_stat(id) {
                Ok(s) => s,
                Err(Error::Status(404)) if pre.length.is_none() && pre.compare.is_none() => {
                    if expected.is_some_and(|v| v.iter().any(|&b| b != 0)) {
                        return Err(Error::Status(412));
                    }
                    let mut clear = vec![];
                    extend(&mut clear, off.unwrap_or(0))?;
                    clear.extend(data);
                    match self.put(
                        id,
                        &clear,
                        Precondition {
                            absent: true,
                            ..Default::default()
                        },
                    ) {
                        Err(Error::Status(412)) if !pre.absent => continue,
                        r => return Ok((r?, off.unwrap_or(0))),
                    }
                }
                Err(e) => return Err(e),
            };
            let length = plain_len(stat.length)?;
            if pre.absent || pre.length.is_some_and(|n| n != length) {
                return Err(Error::Status(412));
            }
            let at = off.unwrap_or(length);
            let end = at.checked_add(data.len() as u64).ok_or(Error::Range)?;
            // A complete frame overwrite needs no read. Guard the observed EOF
            // so that a concurrent extension cannot turn it into a partial one.
            if expected.is_none()
                && pre.compare.is_none()
                && !data.is_empty()
                && at <= length
                && at.is_multiple_of(BLOCK)
                && (end.is_multiple_of(BLOCK) || end >= length)
            {
                let first = at / BLOCK;
                let raw = encrypt(k, &id, first, data)?;
                let guard = Precondition {
                    length: Some(stat.length),
                    ..Default::default()
                };
                match self.write(id, 0x103, first * FRAME, &raw, guard) {
                    Err(Error::Status(412)) => continue,
                    result => {
                        let mut info = result?.0;
                        info.length = plain_len(info.length)?;
                        return Ok((info, at));
                    }
                }
            }
            let mut first = at.min(length) / BLOCK;
            let mut stop = end;
            if let Some((pos, bytes)) = pre.compare {
                let n = pos.checked_add(bytes.len() as u64).ok_or(Error::Range)?;
                if n > length {
                    return Err(Error::Status(412));
                }
                first = first.min(pos / BLOCK);
                stop = stop.max(n);
            }
            let base = first * BLOCK;
            let wire = first * FRAME;
            let limit = stat.length.min(
                stop.div_ceil(BLOCK)
                    .max(first + 1)
                    .checked_mul(FRAME)
                    .ok_or(Error::Range)?,
            );
            let old = if limit > wire {
                match self.read_raw(
                    id,
                    Some((wire, limit - wire)),
                    Some(Precondition {
                        length: Some(stat.length),
                        ..Default::default()
                    }),
                ) {
                    Ok(obj) => obj.data,
                    Err(Error::Status(412 | 404)) => continue,
                    Err(e) => return Err(e),
                }
            } else {
                vec![]
            };
            let mut clear = if old.is_empty() {
                vec![]
            } else {
                decrypt(k, &id, first, &old)?
            };
            if let Some((pos, bytes)) = pre.compare {
                Precondition {
                    compare: Some((pos - base, bytes)),
                    ..Default::default()
                }
                .check(&clear)?
            }
            if data.is_empty() {
                return Ok((Info { length, ..stat }, at));
            }
            if end - base > clear.len() as u64 {
                extend(&mut clear, end - base)?
            }
            let dst = &mut clear[(at - base) as usize..(end - base) as usize];
            if expected.is_some_and(|v| v != dst) {
                return Err(Error::Status(412));
            }
            dst.copy_from_slice(data);
            let raw = encrypt(k, &id, first, &clear)?;
            let guard = Precondition {
                length: Some(stat.length),
                ..Default::default()
            };
            let result = if old.len() == raw.len() {
                self.raw_cas(id, Scope::Range(wire), &old, &raw, guard)
            } else {
                self.write(
                    id,
                    0x103,
                    wire,
                    &raw,
                    Precondition {
                        compare: (!old.is_empty()).then_some((wire, &old)),
                        ..guard
                    },
                )
                .map(|r| r.0)
            };
            match result {
                Err(Error::Status(412)) => continue,
                Ok(mut info) => {
                    info.length = plain_len(info.length)?;
                    return Ok((info, at));
                }
                Err(e) => return Err(e),
            }
        }
    }
    pub fn truncate(&self, id: ObjectId, length: u64, pre: Precondition<'_>) -> Result<Info> {
        if let Some(k) = &self.key {
            let old = self.read_raw(id, None, None)?;
            let mut clear = decrypt(k, &id, 0, &old.data)?;
            pre.check(&clear)?;
            extend(&mut clear, length)?;
            let mut info = self.raw_cas(
                id,
                Scope::Object,
                &old.data,
                &encrypt(k, &id, 0, &clear)?,
                Precondition::default(),
            )?;
            info.length = plain_len(info.length)?;
            return Ok(info);
        }
        let mut args = length.to_le_bytes().to_vec();
        pre.encode(&mut args);
        let r = self.request(id, 0x105, &args, &[])?;
        let mut d = Read(&r.body);
        let info = d.info()?;
        d.done()?;
        Ok(info)
    }
    pub fn delete(&self, id: ObjectId, pre: Precondition<'_>) -> Result<()> {
        let mut args = vec![];
        if let Some(k) = &self.key {
            if pre.compare.is_some() {
                let old = self.read_raw(id, None, None)?;
                pre.check(&decrypt(k, &id, 0, &old.data)?)?;
                Precondition {
                    length: Some(old.info.length),
                    compare: Some((0, &old.data)),
                    ..Default::default()
                }
                .encode(&mut args)
            } else {
                pre.lengths()?.encode(&mut args)
            }
        } else {
            pre.encode(&mut args)
        }
        let r = self.request(id, 0x106, &args, &[])?;
        Read(&r.body).done()
    }
}
