// SPDX-License-Identifier: GPL-3.0-only
use super::*;

#[derive(Clone, Debug)]
pub(crate) struct Route {
    pub start: ObjectId,
    pub end: Option<ObjectId>,
    pub version: (u64, u64, u64),
    pub epoch: u64,
    pub runtime: Id16,
    pub owner: Id16,
    pub endpoint: Url,
}
impl Route {
    pub fn covers(&self, id: &ObjectId) -> bool {
        self.start <= *id && self.end.is_none_or(|end| *id < end)
    }
}
fn range_end(mut start: ObjectId, prefix: u16) -> Result<Option<ObjectId>> {
    if prefix > 256 {
        return Err(Error::Protocol);
    }
    for bit in prefix..256 {
        if start[usize::from(bit / 8)] & (0x80 >> (bit % 8)) != 0 {
            return Err(Error::Protocol);
        }
    }
    for bit in (0..prefix).rev() {
        let b = &mut start[usize::from(bit / 8)];
        let mask = 0x80 >> (bit % 8);
        *b ^= mask;
        if *b & mask != 0 {
            return Ok(Some(start));
        }
    }
    Ok(None)
}
pub(crate) fn redirect(raw: &[u8], bucket: Id16, key: &ObjectId) -> Result<Route> {
    let mut d = Read(raw);
    let version = (d.u64()?, d.u64()?, d.u64()?);
    if d.array::<16>()? != bucket || version.0 == 0 || version.1 == 0 || version.2 == 0 {
        return Err(Error::Protocol);
    }
    let mut next = Some(d.array::<32>()?);
    let to_end = d.boolean()?;
    let end = d.array::<32>()?;
    let mut found = None;
    for _ in 0..d.var()? {
        let start = d.array::<32>()?;
        if Some(start) != next {
            return Err(Error::Protocol);
        }
        next = range_end(start, d.u16()?)?;
        d.u64()?;
        let epoch = d.u64()?;
        d.byte()?;
        let runtime = d.array::<16>()?;
        let mut owner = None;
        for _ in 0..d.var()? {
            let node = d.array::<16>()?;
            d.take(16)?;
            let role = d.byte()?;
            d.take(7)?;
            if role == 0 && owner.replace(node).is_some() {
                return Err(Error::Protocol);
            }
        }
        if start <= *key && next.is_none_or(|x| *key < x) {
            found = Some((start, next, epoch, runtime, owner.ok_or(Error::Protocol)?))
        }
    }
    if next != (!to_end).then_some(end) {
        return Err(Error::Protocol);
    }
    let (start, end, epoch, runtime, owner) = found.ok_or(Error::Protocol)?;
    let mut target = None;
    for _ in 0..d.var()? {
        let node = d.array::<16>()?;
        for _ in 0..d.var()? {
            let address = d.text()?;
            if node == owner && target.is_none() {
                target = Some(endpoint(address)?)
            }
        }
    }
    for _ in 0..d.var()? {
        d.policy()?;
    }
    d.done()?;
    Ok(Route {
        start,
        end,
        version,
        epoch,
        runtime,
        owner,
        endpoint: target.ok_or(Error::Protocol)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prefixes() {
        assert_eq!(range_end([0; 32], 0).unwrap(), None);
        let mut mid = [0; 32];
        mid[0] = 128;
        assert_eq!(range_end([0; 32], 1).unwrap(), Some(mid));
        assert_eq!(range_end(mid, 1).unwrap(), None);
        assert!(range_end(mid, 0).is_err());
        assert_eq!(range_end([255; 32], 256).unwrap(), None);
    }
}
