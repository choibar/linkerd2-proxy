//! Request metadata for the explicitly negotiated node-H2 wire mode.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use http::{HeaderMap, HeaderValue};
use std::{fmt, net::Ipv4Addr, num::NonZeroU16, str::FromStr};

pub const ALPN: &[u8] = b"dmesh-node-h2/2";
pub const VERSION: u16 = 2;
pub const SOURCE: &str = "dmesh-src";
pub const DESTINATION: &str = "dmesh-dst";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Uid,
    Missing,
    Duplicate,
    Encoding,
    Port,
    Trailers,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid node-H2 metadata: {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PodUid([u8; 16]);

impl FromStr for PodUid {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        if s.len() != 36 {
            return Err(Error::Uid);
        }
        let mut bytes = [0; 16];
        let mut nibble = 0;
        for (i, c) in s.bytes().enumerate() {
            if [8, 13, 18, 23].contains(&i) {
                if c != b'-' {
                    return Err(Error::Uid);
                }
                continue;
            }
            let v = match c {
                b'0'..=b'9' => c - b'0',
                b'a'..=b'f' => c - b'a' + 10,
                b'A'..=b'F' => c - b'A' + 10,
                _ => return Err(Error::Uid),
            };
            bytes[nibble / 2] |= v << (4 * (1 - nibble % 2));
            nibble += 1;
        }
        Ok(Self(bytes))
    }
}
impl fmt::Display for PodUid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, b) in self.0.iter().enumerate() {
            if [4, 6, 8, 10].contains(&i) {
                f.write_str("-")?;
            }
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Metadata {
    pub source: PodUid,
    pub destination: PodUid,
    pub port: NonZeroU16,
    /// Signed Service identity and ClusterIP, independent of the selected Pod.
    pub service: PodUid,
    pub service_ip: Ipv4Addr,
    pub service_port: NonZeroU16,
}
impl Metadata {
    /// The caller supplies a live registered source and a validated, selected
    /// endpoint. Application copies are all removed, including duplicates.
    pub fn insert(self, headers: &mut HeaderMap) {
        let source = URL_SAFE_NO_PAD.encode(self.source.0);
        let mut destination = [0; 40];
        destination[..16].copy_from_slice(&self.destination.0);
        destination[16..18].copy_from_slice(&self.port.get().to_be_bytes());
        destination[18..34].copy_from_slice(&self.service.0);
        destination[34..38].copy_from_slice(&self.service_ip.octets());
        destination[38..].copy_from_slice(&self.service_port.get().to_be_bytes());
        headers.remove(SOURCE);
        headers.remove(DESTINATION);
        headers.insert(SOURCE, HeaderValue::from_str(&source).expect("base64url"));
        headers.insert(
            DESTINATION,
            HeaderValue::from_str(&URL_SAFE_NO_PAD.encode(destination)).expect("base64url"),
        );
    }

    /// Strip both fields on success and failure. No internal metadata reaches
    /// a Host backend, and a decoder error does not corrupt the H2 connection.
    pub fn take(headers: &mut HeaderMap) -> Result<Self, Error> {
        let result = (|| {
            let source = decode::<16>(one(headers, SOURCE)?, 22)?;
            let destination = decode::<40>(one(headers, DESTINATION)?, 54)?;
            let port = NonZeroU16::new(u16::from_be_bytes([destination[16], destination[17]]))
                .ok_or(Error::Port)?;
            Ok(Self {
                source: PodUid(source),
                destination: PodUid(destination[..16].try_into().expect("16 bytes")),
                port,
                service: PodUid(destination[18..34].try_into().expect("16 bytes")),
                service_ip: Ipv4Addr::from(
                    <[u8; 4]>::try_from(&destination[34..38]).expect("4 bytes"),
                ),
                service_port: NonZeroU16::new(u16::from_be_bytes([
                    destination[38],
                    destination[39],
                ]))
                .ok_or(Error::Port)?,
            })
        })();
        headers.remove(SOURCE);
        headers.remove(DESTINATION);
        result
    }
}

fn one<'a>(headers: &'a HeaderMap, name: &str) -> Result<&'a [u8], Error> {
    let mut values = headers.get_all(name).iter();
    let value = values.next().ok_or(Error::Missing)?;
    if values.next().is_some() {
        return Err(Error::Duplicate);
    }
    Ok(value.as_bytes())
}
fn decode<const N: usize>(value: &[u8], encoded_len: usize) -> Result<[u8; N], Error> {
    if value.len() != encoded_len {
        return Err(Error::Encoding);
    }
    let mut out = [0; N];
    if URL_SAFE_NO_PAD
        .decode_slice(value, &mut out)
        .map_err(|_| Error::Encoding)?
        != N
        || URL_SAFE_NO_PAD.encode(out).as_bytes() != value
    {
        return Err(Error::Encoding);
    }
    Ok(out)
}

/// Binding identity and destination cannot be changed in trailers or responses.
pub fn check_no_metadata(headers: &HeaderMap) -> Result<(), Error> {
    if headers.contains_key(SOURCE) || headers.contains_key(DESTINATION) {
        return Err(Error::Trailers);
    }
    Ok(())
}
