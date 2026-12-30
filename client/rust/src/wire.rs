// SPDX-License-Identifier: GPL-3.0-only
use super::*;
use std::net::TcpStream;
use tungstenite::Bytes;
use tungstenite::{client::IntoClientRequest, stream::MaybeTlsStream, Message, WebSocket};
use url::Url;

const CHUNK: usize = 1 << 20;

// A full chunk can go straight through the server's streaming write path.
pub(crate) fn stream_upload(len: usize) -> bool {
    len >= CHUNK
}

const CAPS: u64 = (1 << 13) | (1 << 21) | (1 << 27);
pub trait Encode {
    fn u64(&mut self, n: u64);
    fn length(&mut self, n: usize);
    fn blob(&mut self, b: &[u8]);
}
impl Encode for Vec<u8> {
    fn u64(&mut self, n: u64) {
        self.extend(n.to_le_bytes());
    }
    fn length(&mut self, mut n: usize) {
        while n >= 128 {
            self.push(n as u8 | 128);
            n >>= 7
        }
        self.push(n as u8);
    }
    fn blob(&mut self, b: &[u8]) {
        self.length(b.len());
        self.extend_from_slice(b);
    }
}

pub struct Read<'a>(pub &'a [u8]);
impl<'a> Read<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (b, rest) = self.0.split_at_checked(n).ok_or(Error::Protocol)?;
        self.0 = rest;
        Ok(b)
    }
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn boolean(&mut self) -> Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Protocol),
        }
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    pub fn var(&mut self) -> Result<u64> {
        let mut n = 0;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            if shift == 63 && b > 1 {
                return Err(Error::Protocol);
            }
            n |= u64::from(b & 127) << shift;
            if b < 128 {
                return Ok(n);
            }
        }
        Err(Error::Protocol)
    }
    pub fn blob(&mut self) -> Result<&'a [u8]> {
        let n = self.var()?.try_into().map_err(|_| Error::Protocol)?;
        self.take(n)
    }
    pub fn text(&mut self) -> Result<&'a str> {
        std::str::from_utf8(self.blob()?).map_err(|_| Error::Protocol)
    }
    pub fn done(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Protocol)
        }
    }
    pub fn info(&mut self) -> Result<Info> {
        Ok(Info {
            length: self.u64()?,
            flags: self.u32()?,
            runtime: self.array()?,
            layout: self.u16()?,
        })
    }
    pub fn data(&mut self, stream: Vec<u8>, want: u64) -> Result<Vec<u8>> {
        let mode = self.byte()?;
        if self.u64()? != want {
            return Err(Error::Protocol);
        }
        let inline = self.blob()?;
        self.done()?;
        match mode {
            0 if stream.is_empty() && inline.len() as u64 == want => Ok(inline.to_vec()),
            2 if inline.is_empty() && stream.len() as u64 == want => Ok(stream),
            _ => Err(Error::Protocol),
        }
    }
    pub fn policy(&mut self) -> Result<Id16> {
        let bucket = self.array()?;
        self.u64()?;
        self.text()?;
        self.take(43)?;
        Ok(bucket)
    }
}
pub struct Reply {
    pub status: u64,
    pub patch: Vec<u8>,
    pub body: Bytes,
    pub stream: Vec<u8>,
}
impl Reply {
    pub fn ok(&self) -> Result<Read<'_>> {
        if (200..300).contains(&self.status) {
            Ok(Read(&self.body))
        } else {
            Err(Error::Status(self.status))
        }
    }
}
#[derive(serde::Deserialize)]
pub struct Challenge {
    pub salt: String,
    pub nonce: String,
}
pub fn endpoint(raw: &str) -> Result<Url> {
    let mut u = Url::parse(raw).map_err(|_| Error::Protocol)?;
    if !u.username().is_empty()
        || u.password().is_some()
        || u.host().is_none()
        || u.query().is_some()
        || u.fragment().is_some()
        || !matches!(u.path(), "/" | "/api/ws")
    {
        return Err(Error::Protocol);
    }
    let scheme = match u.scheme() {
        "ws" | "http" => "ws",
        "wss" | "https" => "wss",
        _ => return Err(Error::Protocol),
    };
    u.set_scheme(scheme).map_err(|_| Error::Protocol)?;
    u.set_path("/api/ws");
    Ok(u)
}
pub fn challenge(u: &Url, user: &str, timeout: Duration) -> Result<Challenge> {
    let mut q = u.clone();
    q.set_scheme(if u.scheme() == "wss" { "https" } else { "http" })
        .map_err(|_| Error::Protocol)?;
    q.set_path("/api/auth/challenge");
    q.query_pairs_mut().append_pair("username", user);
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .max_redirects(0)
        .timeout_global(Some(timeout))
        .build()
        .into();
    Ok(agent.get(q.as_str()).call()?.body_mut().read_json()?)
}
type Frame = (u8, u16, Id16, Bytes);
pub struct Session {
    socket: WebSocket<MaybeTlsStream<TcpStream>>,
    pub node: Id16,
    pub cluster: Id16,
    pub bucket: Id16,
    pub marks: HashMap<Id16, u64>,
    pub events: std::collections::VecDeque<(u16, Vec<u8>)>,
}
impl Session {
    pub fn open(
        url: &Url,
        auth: &str,
        selector: &str,
        format: &str,
        timeout: Duration,
    ) -> Result<(Self, Option<(String, String)>)> {
        let mut req = url.as_str().into_client_request()?;
        for (name, val) in [
            ("authorization", auth),
            ("sec-websocket-protocol", "stqr.v3"),
            ("x-stqr-bucket", selector),
            ("x-stqr-format", format),
        ] {
            req.headers_mut()
                .insert(name, val.parse().map_err(|_| Error::Protocol)?);
        }
        let addrs = url.socket_addrs(|| None).map_err(Error::Io)?;
        let mut tcp = None;
        for a in addrs {
            if let Ok(stream) = TcpStream::connect_timeout(&a, timeout) {
                tcp = Some(stream);
                break;
            }
        }
        let tcp = tcp.ok_or(Error::Offline)?;
        tcp.set_read_timeout(Some(timeout))?;
        tcp.set_write_timeout(Some(timeout))?;
        tcp.set_nodelay(true)?;
        let (socket, resp) = tungstenite::client_tls(req, tcp).map_err(|e| match e {
            tungstenite::HandshakeError::Failure(tungstenite::Error::Http(r)) => {
                Error::Status(r.status().as_u16().into())
            }
            _ => Error::Offline,
        })?;
        // A gateway relays frames without returning the upstream upgrade
        // headers. Only a pinned ID can be used there. BUCKET_INFO below
        // verifies that exact ID on the authenticated owner connection.
        let bucket_hex = match resp.headers().get("x-stqr-bucket") {
            Some(header) => header.as_bytes(),
            None if url.path() == "/api/bucket-tunnel" => selector.as_bytes(),
            None => return Err(Error::Protocol),
        };
        let bucket = hex::decode(bucket_hex)?
            .try_into()
            .map_err(|_| Error::Protocol)?;
        let mut s = Self {
            socket,
            node: [0; 16],
            cluster: [0; 16],
            bucket,
            marks: HashMap::new(),
            events: Default::default(),
        };
        let mut hello = vec![3, 0, 3, 0];
        hello.u64(CAPS);
        hello.blob(b"stqr-rust");
        let reply = s.call(1, random()?, &hello, &[])?;
        let mut d = reply.ok()?;
        if d.u16()? != 3 || d.u64()? & CAPS != CAPS {
            return Err(Error::Protocol);
        }
        s.node = d.array()?;
        s.cluster = d.array()?;
        d.take(16)?;
        d.done()?;
        let mut body = vec![];
        body.blob(hex::encode(bucket).as_bytes());
        let r = s.call(0x10c, random()?, &body, &[])?;
        let mut d = r.ok()?;
        if d.policy()? != bucket {
            return Err(Error::Protocol);
        }
        d.u32()?;
        let encrypted = d.boolean()?;
        let packed = d.text()?;
        let public = d.text()?;
        d.done()?;
        if !encrypted && (!packed.is_empty() || !public.is_empty()) {
            return Err(Error::Protocol);
        }
        Ok((s, encrypted.then(|| (packed.into(), public.into()))))
    }
    pub fn send(&mut self, kind: u8, op: u16, id: Id16, b: &[u8]) -> Result<()> {
        self.send_parts(kind, op, id, b, &[])
    }
    // Keep borrowed payloads separate until framing. Retries reuse caller bytes.
    fn send_parts(
        &mut self,
        kind: u8,
        op: u16,
        id: Id16,
        header: &[u8],
        payload: &[u8],
    ) -> Result<()> {
        let n = header.len().saturating_add(payload.len());
        if n > (16 << 20) - 20 {
            return Err(Error::WireLimit);
        }
        let mut msg = Vec::with_capacity(20 + n);
        msg.extend([1, kind]);
        msg.extend(op.to_le_bytes());
        msg.extend(id);
        msg.extend_from_slice(header);
        msg.extend_from_slice(payload);
        self.socket.send(Message::Binary(msg.into()))?;
        Ok(())
    }
    fn mark(&mut self, raw: &[u8]) -> Result<()> {
        let mut d = Read(raw);
        let boot = d.array()?;
        let seq = d.u64()?;
        d.done()?;
        if boot == [0; 16] || seq == 0 {
            return Err(Error::Protocol);
        }
        let n = self.marks.entry(boot).or_default();
        *n = (*n).max(seq);
        Ok(())
    }
    pub fn receive(&mut self) -> Result<Option<Frame>> {
        let b = match self.socket.read()? {
            Message::Binary(b) => b,
            Message::Ping(_) | Message::Pong(_) => return Ok(None),
            Message::Close(_) => return Err(Error::Offline),
            _ => return Err(Error::Protocol),
        };
        let mut d = Read(&b);
        if b.len() > 16 << 20 || d.byte()? != 1 {
            return Err(Error::Protocol);
        }
        let kind = d.byte()?;
        let op = d.u16()?;
        let id = d.array()?;
        if kind == 3 {
            match op {
                0x11a => self.mark(d.0)?,
                0x112 | 0x113 if self.events.len() < 32 => {
                    self.events.push_back((op, d.0.to_vec()))
                }
                0x112 | 0x113 => return Err(Error::Resync),
                _ => return Err(Error::Offline),
            }
            return Ok(None);
        }
        Ok(Some((kind, op, id, b.slice(20..))))
    }
    pub fn call(&mut self, op: u16, id: Id16, body: &[u8], upload: &[u8]) -> Result<Reply> {
        let (inline, streamed) = if !stream_upload(upload.len()) {
            (upload, &[][..])
        } else {
            (&[][..], upload)
        };
        self.send_parts(1, op, id, body, inline)?;
        for (i, p) in streamed.chunks(CHUNK).enumerate() {
            let mut b = id.to_vec();
            b.u64(upload.len() as u64);
            b.u64((i * CHUNK) as u64);
            b.length(p.len());
            self.send_parts(4, op, random()?, &b, p)?;
        }
        let mut stream = vec![];
        let mut total = None;
        loop {
            let Some((kind, opcode, rid, raw)) = self.receive()? else {
                continue;
            };
            if opcode != op {
                return Err(Error::Protocol);
            }
            let mut d = Read(&raw);
            if kind == 4 {
                if d.array::<16>()? != id {
                    return Err(Error::Protocol);
                }
                let len = d.u64()?;
                if *total.get_or_insert(len) != len || d.u64()? != stream.len() as u64 {
                    return Err(Error::Protocol);
                }
                let data = d.blob()?;
                d.done()?;
                if data.is_empty()
                    || data.len() > CHUNK
                    || data.len() as u64 > len - stream.len() as u64
                {
                    return Err(Error::Protocol);
                }
                stream.extend(data);
                continue;
            }
            if kind != 2 || rid != id || total.is_some_and(|n| n != stream.len() as u64) {
                return Err(Error::Protocol);
            }
            let status = d.var()?;
            let mut headers = Read(d.blob()?);
            let mut patch = vec![];
            let mut seen = std::collections::HashSet::new();
            for _ in 0..headers.var()? {
                let tag = headers.var()?;
                let v = headers.blob()?;
                if !seen.insert(tag) || seen.len() > 64 {
                    return Err(Error::Protocol);
                }
                match tag {
                    2 => patch = v.to_vec(),
                    48 | 49 => self.mark(v)?,
                    _ => {}
                }
            }
            headers.done()?;
            // Never report a successful accepted mutation without a prefix
            // that a subsequent Sync can fence, or a confirmed prefix.
            if op == 0x118
                && (200..300).contains(&status)
                && !seen.contains(&48)
                && !seen.contains(&49)
            {
                return Err(Error::Protocol);
            }
            return Ok(Reply {
                status,
                patch,
                body: raw.slice(raw.len() - d.0.len()..),
                stream,
            });
        }
    }
}

#[test]
fn rejects_malformed_fields_and_short_streams() {
    assert!(Read(&[0x80]).var().is_err());
    assert!(Read(&[0xfe; 10]).var().is_err());
    assert!(Read(&[2]).boolean().is_err());
    assert!(Read(&[3, 1]).blob().is_err());
    let mut body = vec![2];
    body.u64(3);
    body.blob(&[]);
    assert!(Read(&body).data(vec![1, 2], 3).is_err());
    assert_eq!(Read(&body).data(vec![1, 2, 3], 3).unwrap(), [1, 2, 3]);
}
