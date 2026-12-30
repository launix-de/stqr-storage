// SPDX-License-Identifier: GPL-3.0-only
//! Unbound, challenge-authenticated operations. Control requests never follow redirects.
use super::*;

pub struct Account {
    pub(crate) seed: Url,
    pub(crate) user: String,
    pub(crate) credential: Arc<Credential>,
    initial: Mutex<Option<String>>,
    pub(crate) timeout: Duration,
}
impl Account {
    pub fn login(address: &str, user: &str, password: &str, timeout: Duration) -> Result<Self> {
        if user.is_empty() || user.contains(':') || timeout.is_zero() {
            return Err(Error::Protocol);
        }
        let seed = endpoint(address)?;
        let c = wire::challenge(&seed, user, timeout)?;
        let credential = Arc::new(Credential::derive(password, &c.salt)?);
        let proof = credential.sign(user, &c.salt, &c.nonce)?;
        Ok(Self {
            initial: Mutex::new(Some(proof)),
            seed,
            user: user.into(),
            credential,
            timeout,
        })
    }
    pub(crate) fn proof(&self) -> Result<String> {
        if let Some(proof) = self.initial.lock().unwrap().take() {
            return Ok(proof);
        }
        let c = wire::challenge(&self.seed, &self.user, self.timeout)?;
        self.credential.sign(&self.user, &c.salt, &c.nonce)
    }
    pub(crate) fn open(&self, selector: &str, format: &str, raw: Option<bool>) -> Result<Client> {
        Client::open(self, selector, format, raw)
    }
    /// Explicit opaque access, including ciphertext IDs and lengths. Always
    /// route via the seed gateway, even when an owner advertises another URL.
    pub fn raw(&self, id: Id16, format: &str, encrypted: bool) -> Result<Client> {
        let c = self.open(&hex::encode(id), format, Some(encrypted))?;
        if c.bucket != id {
            return Err(Error::Protocol);
        }
        Ok(c)
    }
    fn request(&self, op: u16, id: Id16, body: &[u8]) -> Result<Vec<u8>> {
        let mut u = self.seed.clone();
        u.set_scheme(if u.scheme() == "wss" { "https" } else { "http" })
            .map_err(|_| Error::Protocol)?;
        u.set_path("/api/message");
        let mut msg = vec![1, 1];
        msg.extend(op.to_le_bytes());
        msg.extend(id);
        msg.extend(body);
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .max_redirects(0)
            .timeout_global(Some(self.timeout))
            .http_status_as_error(false)
            .build()
            .into();
        let mut r = agent
            .post(u.as_str())
            .header("authorization", self.proof()?)
            .header("content-type", "application/octet-stream")
            .send(msg.as_slice())?;
        let status = r.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(Error::Status(status.into()));
        }
        let data = r.body_mut().with_config().limit(16 << 20).read_to_vec()?;
        let mut d = Read(&data);
        if d.take(2)? != [1, 2]
            || d.u16()? != op
            || d.array::<16>()? != id
            || d.var()? != u64::from(status)
        {
            return Err(Error::Protocol);
        }
        d.blob()?;
        Ok(d.0.to_vec())
    }
    fn inventory(&self, mode: u8, key: &str) -> Result<Vec<u8>> {
        let mut body = vec![mode];
        body.blob(key.as_bytes());
        let reply = self.request(0x124, random()?, &body)?;
        let mut d = Read(&reply);
        let json = d.blob()?.to_vec();
        d.done()?;
        Ok(json)
    }
    pub fn visible_buckets(&self, after: &str) -> Result<Vec<u8>> {
        self.inventory(0, after)
    }
    pub fn export_grants(&self, id: Id16) -> Result<Vec<u8>> {
        self.inventory(1, &hex::encode(id))
    }
    pub fn public_account(&self, name: &str) -> Result<Vec<u8>> {
        self.inventory(2, name)
    }
    pub fn create_bucket(&self, name: &str, encrypted: bool, prefix: bool) -> Result<Id16> {
        let id = random()?;
        self.create_bucket_with_id(id, name, encrypted, prefix)?;
        Ok(id)
    }
    /// Supply the same ID and fields when retrying an interrupted creation.
    pub fn create_bucket_with_id(
        &self,
        id: Id16,
        name: &str,
        encrypted: bool,
        prefix: bool,
    ) -> Result<()> {
        let mut b = 1u16.to_le_bytes().to_vec();
        b.extend(id);
        b.blob(name.as_bytes());
        b.extend([
            0xff, b'S', b'T', b'Q', b'R', b'D', b'E', b'F', b'A', b'U', b'L', b'T', 1, 0, 0, 0,
        ]);
        b.push(0);
        b.u64(0);
        b.push(1);
        b.u64(0);
        b.extend([0; 4]);
        b.push(encrypted as u8);
        if encrypted && prefix {
            b.blob(&[])
        }
        self.request(0x2034, id, &b)?;
        Ok(())
    }
    pub fn clone_bucket(&self, source: Id16, id: Id16, name: &str) -> Result<()> {
        let mut b = source.to_vec();
        b.extend(id);
        b.blob(name.as_bytes());
        self.request(0x2029, id, &b)?;
        Ok(())
    }
    pub fn delete_bucket(&self, id: Id16) -> Result<()> {
        self.request(0x2008, random()?, &id)?;
        Ok(())
    }
    pub fn create_recovery_user(&self, name: &str, public: &str) -> Result<Id16> {
        let id = random()?;
        let mut body = id.to_vec();
        body.blob(name.as_bytes());
        body.extend([0, 1]);
        body.blob(public.as_bytes());
        self.request(0x200b, random()?, &body)?;
        Ok(id)
    }
    pub fn grant(&self, id: Id16, user: Id16, rights: u32, packed: &str) -> Result<()> {
        let mut b = id.to_vec();
        b.extend(user);
        b.extend(rights.to_le_bytes());
        b.blob(packed.as_bytes());
        self.request(0x2009, random()?, &b)?;
        Ok(())
    }
}
