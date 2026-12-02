//! Encrypted loopback channel between `citadeldb-mcp` processes that serve one vault.

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use citadel::core::{ARGON2_SALT_SIZE, KEY_SIZE};
use citadel::Argon2Profile;
use snow::StatelessTransportState;
use zeroize::Zeroizing;

/// The pattern `citadeldb-sync` uses: both ends prove one pre-shared key.
const NOISE_PATTERN: &str = "Noise_NNpsk0_25519_ChaChaPoly_BLAKE2s";
const PROLOGUE: &[u8] = b"citadeldb-mcp shared serving 1";
const SIDECAR_SUFFIX: &str = ".citadel-serve";
const MAX_FRAME: usize = 65535;
const TAG: usize = 16;
const MAX_PAYLOAD: usize = MAX_FRAME - TAG;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A holder answers once its models are loaded, which can take longer than a handshake.
const HOLDER_WAIT: Duration = Duration::from_secs(120);

/// Why a process could not join the holder of a vault.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ConnectError {
    /// Nothing listens at the endpoint: it was left behind by a holder that is gone.
    Unreachable,
    Refused(String),
}

/// Where the process that holds a vault accepts the others, published beside the vault.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Endpoint {
    pub port: u16,
    pub salt: [u8; ARGON2_SALT_SIZE],
}

impl Endpoint {
    fn path(db: &str) -> PathBuf {
        PathBuf::from(format!("{db}{SIDECAR_SUFFIX}"))
    }

    /// Replace the sidecar in one step, so a reader never sees half of it.
    pub fn publish(&self, db: &str) -> io::Result<()> {
        let path = Self::path(db);
        let staged = PathBuf::from(format!("{db}{SIDECAR_SUFFIX}.tmp"));
        let salt: String = self.salt.iter().map(|byte| format!("{byte:02x}")).collect();
        std::fs::write(&staged, format!("{} {salt}\n", self.port))?;
        std::fs::rename(&staged, path)
    }

    /// `None` when no process has published one, or when the file is not an endpoint.
    pub fn read(db: &str) -> Option<Self> {
        let text = std::fs::read_to_string(Self::path(db)).ok()?;
        let (port, salt_hex) = text.trim().split_once(' ')?;
        let mut salt = [0u8; ARGON2_SALT_SIZE];
        if salt_hex.len() != 2 * salt.len() || !salt_hex.is_ascii() {
            return None;
        }
        for (byte, pair) in salt.iter_mut().zip(salt_hex.as_bytes().chunks(2)) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
        }
        Some(Self {
            port: port.parse().ok()?,
            salt,
        })
    }

    pub fn withdraw(db: &str) {
        let _ = std::fs::remove_file(Self::path(db));
    }
}

/// The channel key: only a process that holds the passphrase and can read the sidecar derives it.
pub(crate) fn channel_key(
    passphrase: &[u8],
    salt: &[u8; ARGON2_SALT_SIZE],
) -> Result<Zeroizing<[u8; KEY_SIZE]>, String> {
    citadel::crypto::kdf::derive_mk_with_profile(passphrase, salt, Argon2Profile::Iot)
        .map_err(|error| format!("derive the channel key: {error}"))
}

/// Reach the holder at `port` and prove `key` to it.
pub(crate) fn connect(port: u16, key: &[u8; KEY_SIZE]) -> Result<(Reader, Writer), ConnectError> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let stream = TcpStream::connect_timeout(&address, HANDSHAKE_TIMEOUT)
        .map_err(|_| ConnectError::Unreachable)?;
    initiate(stream, key).map_err(ConnectError::Refused)
}

fn initiate(mut stream: TcpStream, key: &[u8; KEY_SIZE]) -> Result<(Reader, Writer), String> {
    let mut handshake = builder(key)?
        .build_initiator()
        .map_err(|error| format!("start the channel: {error}"))?;
    let mut buffer = [0u8; MAX_FRAME];
    let noise = with_handshake_timeout(&mut stream, HOLDER_WAIT, |stream| {
        let length = handshake
            .write_message(&[], &mut buffer)
            .map_err(|error| format!("start the channel: {error}"))?;
        write_frame(stream, &buffer[..length]).map_err(|error| error.to_string())?;
        // A holder drops the connection of a process whose key it cannot verify.
        let reply = read_frame(stream)
            .ok()
            .flatten()
            .ok_or_else(|| WRONG_KEY.to_string())?;
        handshake
            .read_message(&reply, &mut buffer)
            .map_err(|_| WRONG_KEY.to_string())?;
        handshake
            .into_stateless_transport_mode()
            .map_err(|error| format!("start the channel: {error}"))
    })?;
    split(stream, noise)
}

/// Answer one process that reached this holder; it must prove `key`.
pub(crate) fn accept(
    mut stream: TcpStream,
    key: &[u8; KEY_SIZE],
) -> Result<(Reader, Writer), String> {
    let mut handshake = builder(key)?
        .build_responder()
        .map_err(|error| format!("start the channel: {error}"))?;
    let mut buffer = [0u8; MAX_FRAME];
    let noise = with_handshake_timeout(&mut stream, HANDSHAKE_TIMEOUT, |stream| {
        let opening = read_frame(stream)
            .map_err(|error| error.to_string())?
            .ok_or("the other process closed the channel")?;
        handshake
            .read_message(&opening, &mut buffer)
            .map_err(|_| WRONG_KEY.to_string())?;
        let length = handshake
            .write_message(&[], &mut buffer)
            .map_err(|error| format!("start the channel: {error}"))?;
        write_frame(stream, &buffer[..length]).map_err(|error| error.to_string())?;
        handshake
            .into_stateless_transport_mode()
            .map_err(|error| format!("start the channel: {error}"))
    })?;
    split(stream, noise)
}

const WRONG_KEY: &str = "the two processes do not hold the same passphrase for this vault";

fn builder(key: &[u8; KEY_SIZE]) -> Result<snow::Builder<'_>, String> {
    snow::Builder::new(NOISE_PATTERN.parse().expect("valid pattern"))
        .psk(0, key)
        .and_then(|builder| builder.prologue(PROLOGUE))
        .map_err(|error| format!("start the channel: {error}"))
}

/// A peer that never answers must not hold the handshake open; an idle session may.
fn with_handshake_timeout<T>(
    stream: &mut TcpStream,
    wait: Duration,
    handshake: impl FnOnce(&mut TcpStream) -> Result<T, String>,
) -> Result<T, String> {
    let timeouts = |stream: &TcpStream, timeout| {
        stream
            .set_read_timeout(timeout)
            .and_then(|()| stream.set_write_timeout(timeout))
            .and_then(|()| stream.set_nodelay(true))
            .map_err(|error| error.to_string())
    };
    timeouts(stream, Some(wait))?;
    let result = handshake(stream)?;
    timeouts(stream, None)?;
    Ok(result)
}

fn split(stream: TcpStream, noise: StatelessTransportState) -> Result<(Reader, Writer), String> {
    let noise = Arc::new(noise);
    let reading = stream.try_clone().map_err(|error| error.to_string())?;
    Ok((
        Reader {
            stream: reading,
            noise: Arc::clone(&noise),
            nonce: 0,
            plain: Vec::new(),
            taken: 0,
        },
        Writer {
            stream,
            noise,
            nonce: 0,
        },
    ))
}

fn write_frame(stream: &mut TcpStream, frame: &[u8]) -> io::Result<()> {
    stream.write_all(&(frame.len() as u16).to_le_bytes())?;
    stream.write_all(frame)
}

/// `None` at a clean end between frames.
fn read_frame(stream: &mut TcpStream) -> io::Result<Option<Vec<u8>>> {
    let mut length = [0u8; 2];
    let mut filled = 0;
    while filled < length.len() {
        match stream.read(&mut length[filled..])? {
            0 if filled == 0 => return Ok(None),
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            read => filled += read,
        }
    }
    let mut frame = vec![0u8; usize::from(u16::from_le_bytes(length))];
    stream.read_exact(&mut frame)?;
    Ok(Some(frame))
}

/// The decrypting half; reads end when the other process closes its writer.
pub(crate) struct Reader {
    stream: TcpStream,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
    plain: Vec<u8>,
    taken: usize,
}

impl Read for Reader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.taken == self.plain.len() {
            let Some(frame) = read_frame(&mut self.stream)? else {
                return Ok(0);
            };
            self.plain.resize(frame.len(), 0);
            let length = self
                .noise
                .read_message(self.nonce, &frame, &mut self.plain)
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "channel frame rejected")
                })?;
            self.plain.truncate(length);
            self.nonce += 1;
            self.taken = 0;
        }
        let count = out.len().min(self.plain.len() - self.taken);
        out[..count].copy_from_slice(&self.plain[self.taken..self.taken + count]);
        self.taken += count;
        Ok(count)
    }
}

/// The encrypting half; dropping it ends the other process's reads.
pub(crate) struct Writer {
    stream: TcpStream,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = bytes.len().min(MAX_PAYLOAD);
        let mut frame = [0u8; MAX_FRAME];
        let length = self
            .noise
            .write_message(self.nonce, &bytes[..count], &mut frame)
            .map_err(|error| io::Error::other(error.to_string()))?;
        self.nonce += 1;
        write_frame(&mut self.stream, &frame[..length])?;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = self.stream.shutdown(std::net::Shutdown::Write);
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    type Joined<E> = Result<(Reader, Writer), E>;

    fn pair(
        holder_key: [u8; KEY_SIZE],
        relay_key: [u8; KEY_SIZE],
    ) -> (Joined<String>, Joined<ConnectError>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| accept(listener.accept().unwrap().0, &holder_key));
            let relay = connect(port, &relay_key);
            (holder.join().unwrap(), relay)
        })
    }

    #[test]
    fn bytes_cross_in_both_directions_while_each_side_also_reads() {
        let (holder, relay) = pair([7; KEY_SIZE], [7; KEY_SIZE]);
        let (mut holder_reader, mut holder_writer) = holder.unwrap();
        let (mut relay_reader, mut relay_writer) = relay.unwrap();
        let request: Vec<u8> = (0..200_000u32).map(|index| index as u8).collect();
        let answer: Vec<u8> = request.iter().rev().copied().collect();

        std::thread::scope(|scope| {
            scope.spawn(|| {
                relay_writer.write_all(&request).unwrap();
                drop(relay_writer);
            });
            scope.spawn(|| {
                holder_writer.write_all(&answer).unwrap();
                drop(holder_writer);
            });
            let mut received = Vec::new();
            holder_reader.read_to_end(&mut received).unwrap();
            assert_eq!(received, request);
            let mut returned = Vec::new();
            relay_reader.read_to_end(&mut returned).unwrap();
            assert_eq!(returned, answer);
        });
    }

    #[test]
    fn a_different_key_is_refused_on_both_sides() {
        let (holder, relay) = pair([7; KEY_SIZE], [8; KEY_SIZE]);
        assert_eq!(holder.err().unwrap(), WRONG_KEY);
        assert_eq!(
            relay.err().unwrap(),
            ConnectError::Refused(WRONG_KEY.to_string())
        );
    }

    #[test]
    fn an_endpoint_nobody_listens_on_is_unreachable() {
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        assert_eq!(
            connect(port, &[7; KEY_SIZE]).err().unwrap(),
            ConnectError::Unreachable
        );
    }

    #[test]
    fn a_tampered_frame_ends_the_read_with_an_error() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let key = [7; KEY_SIZE];
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| accept(listener.accept().unwrap().0, &key));
            let (_reader, mut writer) = connect(port, &key).unwrap();
            let (mut reader, _writer) = holder.join().unwrap().unwrap();
            let mut frame = [0u8; MAX_FRAME];
            let length = writer.noise.write_message(0, b"hello", &mut frame).unwrap();
            frame[0] ^= 1;
            write_frame(&mut writer.stream, &frame[..length]).unwrap();
            let error = reader.read(&mut [0u8; 8]).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        });
    }

    #[test]
    fn the_sidecar_round_trips_and_garbage_reads_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("memory.cdl");
        let db = db.to_str().unwrap();
        assert_eq!(Endpoint::read(db), None);

        let endpoint = Endpoint {
            port: 51234,
            salt: std::array::from_fn(|index| index as u8 * 17),
        };
        endpoint.publish(db).unwrap();
        assert_eq!(Endpoint::read(db), Some(endpoint));

        std::fs::write(Endpoint::path(db), "not an endpoint").unwrap();
        assert_eq!(Endpoint::read(db), None);
        Endpoint::withdraw(db);
        assert!(!Endpoint::path(db).exists());
    }

    #[test]
    fn the_channel_key_depends_on_the_passphrase_and_on_the_salt() {
        let key = channel_key(b"passphrase", &[1; ARGON2_SALT_SIZE]).unwrap();
        assert_eq!(
            *key,
            *channel_key(b"passphrase", &[1; ARGON2_SALT_SIZE]).unwrap()
        );
        assert_ne!(
            *key,
            *channel_key(b"passphrase", &[2; ARGON2_SALT_SIZE]).unwrap()
        );
        assert_ne!(
            *key,
            *channel_key(b"other", &[1; ARGON2_SALT_SIZE]).unwrap()
        );
    }
}
