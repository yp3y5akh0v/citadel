//! Encrypted loopback channel between `citadeldb-mcp` processes that serve one vault.

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use citadel::core::{ARGON2_SALT_SIZE, KEY_SIZE, MAC_SIZE};
use citadel::crypto::mac::{hmac_sha256, verify_hmac_sha256};
use citadel::io::durable::read_regular_file_exact;
use citadel::KdfAlgorithm;
use snow::StatelessTransportState;
use zeroize::Zeroizing;

/// The pattern `citadeldb-sync` uses: both ends prove one pre-shared key.
const NOISE_PATTERN: &str = "Noise_NNpsk0_25519_ChaChaPoly_BLAKE2s";
const PROLOGUE: &[u8] = b"citadeldb-mcp shared serving 1";
const SIDECAR_SUFFIX: &str = ".citadel-serve";
/// The sidecar: the port, the key derivation and its salt, then the seal over the port.
const KDF_AT: usize = 2;
const SALT_AT: usize = KDF_AT + Kdf::SIZE;
const SEAL_AT: usize = SALT_AT + ARGON2_SALT_SIZE;
const SIDECAR_SIZE: usize = SEAL_AT + MAC_SIZE;
const MAX_FRAME: usize = 65535;
const TAG: usize = 16;
const MAX_PAYLOAD: usize = MAX_FRAME - TAG;
/// Each handshake message is one public key and one tag.
pub(crate) const MAX_HANDSHAKE_FRAME: usize = 96;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A joining process speaks first and at once; a silent connection is not one.
pub(crate) const OPENING_TIMEOUT: Duration = Duration::from_secs(2);
/// A holder answers once its models are loaded, which can take longer than a handshake.
const HOLDER_WAIT: Duration = Duration::from_secs(120);

/// Why a process could not join the holder of a vault.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ConnectError {
    /// Nothing listens at the endpoint: it was left behind by a holder that is gone.
    Unreachable,
    Refused(String),
}

/// Where the process that holds a vault accepts the others, and the key they prove to it.
pub(crate) struct Endpoint {
    pub port: u16,
    pub key: Zeroizing<[u8; KEY_SIZE]>,
}

impl Endpoint {
    fn path(db: &str) -> PathBuf {
        PathBuf::from(format!("{db}{SIDECAR_SUFFIX}"))
    }

    /// Publish `port` beside the vault, sealed with `passphrase` under a fresh salt. The salt is
    /// half of the channel key, so only the owner may read the file; it is replaced in one step.
    pub fn publish(db: &str, port: u16, passphrase: &[u8], kdf: Kdf) -> io::Result<Self> {
        let salt = citadel::crypto::kdf::generate_salt();
        let secret = Secret::derive(passphrase, &salt, kdf).map_err(io::Error::other)?;
        let mut sidecar = [0u8; SIDECAR_SIZE];
        sidecar[..KDF_AT].copy_from_slice(&port.to_le_bytes());
        sidecar[KDF_AT..SALT_AT].copy_from_slice(&kdf.encode());
        sidecar[SALT_AT..SEAL_AT].copy_from_slice(&salt);
        sidecar[SEAL_AT..].copy_from_slice(&secret.seal(port));

        let staged = PathBuf::from(format!("{db}{SIDECAR_SUFFIX}.tmp"));
        // Never written through whatever a crashed or hostile process left at this name.
        let _ = std::fs::remove_file(&staged);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(&staged)?.write_all(&sidecar)?;
        std::fs::rename(&staged, Self::path(db))?;
        Ok(Self {
            port,
            key: secret.channel_key(),
        })
    }

    /// `None` when no process has published one. A sidecar that `passphrase` did not seal is an
    /// error: the key is never shown to a listener that anyone could have named there.
    pub fn read(db: &str, passphrase: &[u8]) -> Result<Option<Self>, String> {
        let Ok((sidecar, _)) = read_regular_file_exact::<SIDECAR_SIZE>(&Self::path(db)) else {
            return Ok(None);
        };
        let Some(kdf) = Kdf::decode(&field(&sidecar, KDF_AT)) else {
            return Ok(None);
        };
        let port = u16::from_le_bytes(field(&sidecar, 0));
        let secret = Secret::derive(passphrase, &field(&sidecar, SALT_AT), kdf)?;
        if !secret.seals(port, &field(&sidecar, SEAL_AT)) {
            return Err(WRONG_KEY.to_string());
        }
        Ok(Some(Self {
            port,
            key: secret.channel_key(),
        }))
    }

    pub fn withdraw(db: &str) {
        let _ = std::fs::remove_file(Self::path(db));
    }
}

/// The key derivation of a vault. Its endpoint asks the same work of a passphrase, so nothing
/// in the sidecar or on the channel is cheaper to guess against than the vault's own key file.
#[derive(Clone, Copy)]
pub(crate) struct Kdf {
    algorithm: KdfAlgorithm,
    /// Argon2's memory, time and parallelism; PBKDF2 reads the first as its iterations.
    costs: [u32; 3],
}

impl Kdf {
    /// The algorithm's byte, then each cost where `COSTS_AT` says.
    const SIZE: usize = 13;
    const COSTS_AT: [usize; 3] = [1, 5, 9];

    pub fn of(vault: &citadel::Database) -> Self {
        let key_file = vault.key_file();
        Self {
            algorithm: key_file.kdf,
            costs: [
                key_file.kdf_m_cost,
                key_file.kdf_t_cost,
                key_file.kdf_p_cost,
            ],
        }
    }

    fn encode(self) -> [u8; Self::SIZE] {
        let mut bytes = [0u8; Self::SIZE];
        bytes[0] = self.algorithm as u8;
        for (at, cost) in Self::COSTS_AT.into_iter().zip(self.costs) {
            bytes[at..at + 4].copy_from_slice(&cost.to_le_bytes());
        }
        bytes
    }

    /// `None` for an algorithm this version does not know.
    fn decode(bytes: &[u8; Self::SIZE]) -> Option<Self> {
        Some(Self {
            algorithm: KdfAlgorithm::from_u8(bytes[0])?,
            costs: Self::COSTS_AT.map(|at| u32::from_le_bytes(field(bytes, at))),
        })
    }
}

/// The `N` bytes of `record` from `at` on.
fn field<const N: usize>(record: &[u8], at: usize) -> [u8; N] {
    let mut bytes = [0u8; N];
    bytes.copy_from_slice(&record[at..at + N]);
    bytes
}

/// What the passphrase and a sidecar's salt give: the seal of that sidecar and the channel key.
struct Secret(Zeroizing<[u8; KEY_SIZE]>);

impl Secret {
    /// Fails for costs the engine refuses, which a sidecar that nobody sealed may ask.
    fn derive(passphrase: &[u8], salt: &[u8; ARGON2_SALT_SIZE], kdf: Kdf) -> Result<Self, String> {
        let [memory, time, parallelism] = kdf.costs;
        citadel::crypto::kdf::derive_mk(kdf.algorithm, passphrase, salt, memory, time, parallelism)
            .map(Self)
            .map_err(|error| format!("derive the channel key: {error}"))
    }

    /// Proves that a process holding the passphrase published `port`.
    fn seal(&self, port: u16) -> [u8; MAC_SIZE] {
        hmac_sha256(&*self.0, &sealed(port))
    }

    fn seals(&self, port: u16, seal: &[u8; MAC_SIZE]) -> bool {
        verify_hmac_sha256(&*self.0, &sealed(port), seal)
    }

    /// The key both ends of the channel prove to each other.
    fn channel_key(&self) -> Zeroizing<[u8; KEY_SIZE]> {
        Zeroizing::new(hmac_sha256(&*self.0, b"channel"))
    }
}

/// What a seal covers; nothing else the secret authenticates starts like it.
fn sealed(port: u16) -> Vec<u8> {
    [b"endpoint".as_slice(), &port.to_le_bytes()].concat()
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
        let reply = read_handshake(stream, Instant::now() + HOLDER_WAIT)
            .map_err(|_| WRONG_KEY.to_string())?;
        handshake
            .read_message(&reply, &mut buffer)
            .map_err(|_| WRONG_KEY.to_string())?;
        handshake
            .into_stateless_transport_mode()
            .map_err(|error| format!("start the channel: {error}"))
    })?;
    split(stream, noise)
}

/// Answer a process whose opening message the holder has read; it must have made it with `key`.
pub(crate) fn answer(
    mut stream: TcpStream,
    opening: &[u8],
    key: &[u8; KEY_SIZE],
) -> Result<(Reader, Writer), String> {
    let mut handshake = builder(key)?
        .build_responder()
        .map_err(|error| format!("start the channel: {error}"))?;
    let mut buffer = [0u8; MAX_FRAME];
    let noise = with_handshake_timeout(&mut stream, HANDSHAKE_TIMEOUT, |stream| {
        handshake
            .read_message(opening, &mut buffer)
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

/// One handshake message, read against a deadline for the whole of it: sending a byte at a
/// time gains no time, and a length no handshake has is refused before it is waited for.
fn read_handshake(stream: &mut TcpStream, deadline: Instant) -> Result<Vec<u8>, String> {
    let mut length = [0u8; 2];
    read_by(stream, &mut length, deadline)?;
    let length = usize::from(u16::from_le_bytes(length));
    if length > MAX_HANDSHAKE_FRAME {
        return Err("the other process sent no handshake".to_string());
    }
    let mut frame = vec![0u8; length];
    read_by(stream, &mut frame, deadline)?;
    Ok(frame)
}

fn read_by(stream: &mut TcpStream, buffer: &mut [u8], deadline: Instant) -> Result<(), String> {
    let mut filled = 0;
    while filled < buffer.len() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err("the other process did not finish its handshake in time".to_string());
        }
        stream
            .set_read_timeout(Some(left))
            .map_err(|error| error.to_string())?;
        match stream.read(&mut buffer[filled..]) {
            Ok(0) => return Err("the other process closed the channel".to_string()),
            Ok(read) => filled += read,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(())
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

    /// The responder's side as one blocking call: read the opening, then answer it.
    fn accept(mut stream: TcpStream, key: &[u8; KEY_SIZE]) -> Joined<String> {
        let opening = read_handshake(&mut stream, Instant::now() + OPENING_TIMEOUT)?;
        answer(stream, &opening, key)
    }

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
    fn an_opening_sent_a_byte_at_a_time_is_cut_off_at_the_deadline() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let mut slow = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
                for byte in [48u8, 0, 1, 2, 3, 4] {
                    if slow.write_all(&[byte]).is_err() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(500));
                }
            });
            let started = Instant::now();
            let refused = accept(listener.accept().unwrap().0, &[7; KEY_SIZE]);
            assert!(refused.is_err());
            assert!(
                started.elapsed() < OPENING_TIMEOUT + Duration::from_millis(700),
                "each byte restarted the wait: {:?}",
                started.elapsed()
            );
        });
    }

    #[test]
    fn an_opening_longer_than_a_handshake_is_refused_unread() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut peer = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
        peer.write_all(&u16::MAX.to_le_bytes()).unwrap();

        let started = Instant::now();
        let refused = accept(listener.accept().unwrap().0, &[7; KEY_SIZE]);
        assert_eq!(
            refused.err().unwrap(),
            "the other process sent no handshake"
        );
        assert!(started.elapsed() < Duration::from_secs(1));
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

    /// A vault path in a fresh folder, with the folder that keeps it alive.
    fn vault() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("memory.cdl").to_str().unwrap().to_owned();
        (dir, db)
    }

    /// A key derivation light enough for a test.
    const LIGHT: Kdf = Kdf {
        algorithm: KdfAlgorithm::Argon2id,
        costs: [32, 1, 1],
    };

    #[test]
    fn an_endpoint_gives_its_key_only_to_the_passphrase_that_sealed_it() {
        let (_dir, db) = vault();
        assert!(Endpoint::read(&db, b"passphrase").unwrap().is_none());

        let published = Endpoint::publish(&db, 51234, b"passphrase", LIGHT).unwrap();
        let read = Endpoint::read(&db, b"passphrase").unwrap().unwrap();
        assert_eq!((read.port, *read.key), (51234, *published.key));
        assert_eq!(Endpoint::read(&db, b"other").err().unwrap(), WRONG_KEY);

        let again = Endpoint::publish(&db, 51234, b"passphrase", LIGHT).unwrap();
        assert_ne!(
            *again.key, *published.key,
            "every endpoint has its own salt"
        );
        Endpoint::withdraw(&db);
        assert!(!Endpoint::path(&db).exists());
    }

    #[test]
    fn a_seal_covers_the_port_the_key_derivation_and_the_salt() {
        let (_dir, db) = vault();
        Endpoint::publish(&db, 51234, b"passphrase", LIGHT).unwrap();
        let sealed = std::fs::read(Endpoint::path(&db)).unwrap();
        assert_eq!(sealed.len(), SIDECAR_SIZE);

        for moved in [0, KDF_AT + 1, SALT_AT, SEAL_AT] {
            let mut sidecar = sealed.clone();
            sidecar[moved] ^= 1;
            std::fs::write(Endpoint::path(&db), sidecar).unwrap();
            assert_eq!(
                Endpoint::read(&db, b"passphrase").err().unwrap(),
                WRONG_KEY,
                "byte {moved}"
            );
        }
    }

    #[test]
    fn an_endpoint_asks_the_work_it_was_published_with() {
        let (_dir, db) = vault();
        let heavier = Kdf {
            costs: [64, 2, 1],
            ..LIGHT
        };
        let published = Endpoint::publish(&db, 51234, b"passphrase", heavier).unwrap();
        let mut sidecar = std::fs::read(Endpoint::path(&db)).unwrap();
        assert_eq!(sidecar[KDF_AT..SALT_AT], heavier.encode());
        let read = Endpoint::read(&db, b"passphrase").unwrap().unwrap();
        assert_eq!(*read.key, *published.key);

        let key = |kdf| {
            let secret = Secret::derive(b"passphrase", &[1; ARGON2_SALT_SIZE], kdf).unwrap();
            *secret.channel_key()
        };
        assert_ne!(
            key(LIGHT),
            key(heavier),
            "the work asked is part of the key"
        );

        sidecar[KDF_AT] = 7;
        std::fs::write(Endpoint::path(&db), &sidecar).unwrap();
        assert!(
            Endpoint::read(&db, b"passphrase").unwrap().is_none(),
            "a derivation this version does not know"
        );

        sidecar[KDF_AT] = KdfAlgorithm::Argon2id as u8;
        sidecar[KDF_AT + 5] = citadel::core::ARGON2_MAX_T_COST as u8 + 1;
        std::fs::write(Endpoint::path(&db), &sidecar).unwrap();
        let refused = Endpoint::read(&db, b"passphrase").err().unwrap();
        assert!(refused.contains("time cost too high"), "{refused}");
    }

    #[test]
    fn only_a_regular_file_of_the_sidecars_size_is_an_endpoint() {
        let (_dir, db) = vault();
        std::fs::write(Endpoint::path(&db), "not an endpoint").unwrap();
        assert!(Endpoint::read(&db, b"passphrase").unwrap().is_none());
        Endpoint::withdraw(&db);

        std::fs::create_dir(Endpoint::path(&db)).unwrap();
        assert!(Endpoint::read(&db, b"passphrase").unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_link_to_an_endpoint_is_not_one() {
        let (_dir, db) = vault();
        let (_elsewhere, other) = vault();
        Endpoint::publish(&other, 51234, b"passphrase", LIGHT).unwrap();
        assert!(Endpoint::read(&other, b"passphrase").unwrap().is_some());

        std::os::unix::fs::symlink(Endpoint::path(&other), Endpoint::path(&db)).unwrap();
        assert!(Endpoint::read(&db, b"passphrase").unwrap().is_none());
    }
}
