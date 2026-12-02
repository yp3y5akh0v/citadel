//! The process that holds a vault serves the other `citadeldb-mcp` processes that ask for it.

use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use citadel::core::KEY_SIZE;
use citadel_mem::MemoryEngine;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::channel::{self, Endpoint, Kdf};

/// One line of a joining process: the terms it was started with.
pub(crate) const MAX_TERMS_BYTES: u64 = 16 * 1024;
pub(crate) const ACCEPTED: &str = "accepted";
/// Tells a joined process to send nothing more: its holder is letting go of the vault.
pub(crate) const LEAVING: &str = r#"{"jsonrpc":"2.0","method":"notifications/citadel/leaving"}"#;
/// The last line of a session whose holder left in order: every request it read was answered.
pub(crate) const DRAINED: &str = r#"{"jsonrpc":"2.0","method":"notifications/citadel/drained"}"#;
const MAX_SESSIONS: usize = 32;
/// Connections that have not proved the passphrase yet; they never count as sessions.
const MAX_UNPROVEN: usize = 8;
const OPENING_POLL: Duration = Duration::from_millis(5);
/// A client that closed a server's input ends the process about two seconds later.
const LEAVE_WAIT: Duration = Duration::from_millis(1500);

/// Set once this process lets go of its vault: joined sessions finish the work they read.
static LEFT: AtomicBool = AtomicBool::new(false);

type Joined = Arc<Mutex<Vec<Arc<Mutex<channel::Writer>>>>>;

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A vault opened for serving and shared with the processes that join it.
pub(crate) struct Holding {
    pub mem: Arc<MemoryEngine>,
    endpoint: Published,
    joined: Joined,
    sessions: Arc<AtomicUsize>,
}

impl Holding {
    /// Ask the joined processes to stop sending, answer what they sent, then return.
    pub fn leave(self) {
        let Self {
            endpoint,
            joined,
            sessions,
            ..
        } = self;
        drop(endpoint);
        LEFT.store(true, Ordering::Release);
        for writer in locked(&joined).iter() {
            let mut writer = locked(writer);
            let _ = writeln!(writer, "{LEAVING}").and_then(|()| writer.flush());
        }
        let deadline = Instant::now() + LEAVE_WAIT;
        while sessions.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// Removes the endpoint while this process still holds the vault's lock.
struct Published(String);

impl Drop for Published {
    fn drop(&mut self) {
        Endpoint::withdraw(&self.0);
    }
}

/// The published endpoint of a holder that is not serving yet.
pub(crate) struct Listening {
    listener: TcpListener,
    key: Zeroizing<[u8; KEY_SIZE]>,
    endpoint: Published,
}

impl Listening {
    /// Publish before the models load, so a process that meets the lock queues instead of failing.
    pub fn open(db: &str, passphrase: &[u8], vault: &citadel::Database) -> Result<Self, String> {
        let failed = |error: io::Error| format!("share {db} with other processes: {error}");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(failed)?;
        let port = listener.local_addr().map_err(failed)?.port();
        let Endpoint { key, .. } =
            Endpoint::publish(db, port, passphrase, Kdf::of(vault)).map_err(failed)?;
        Ok(Self {
            listener,
            key,
            endpoint: Published(db.to_owned()),
        })
    }

    /// Serve each process that joins under `terms` as its own client session.
    pub fn serve(self, mem: Arc<MemoryEngine>, terms: Terms) -> Holding {
        let Self {
            listener,
            key,
            endpoint,
        } = self;
        let joined = Joined::default();
        let sessions = Arc::new(AtomicUsize::new(0));
        let holding = Holding {
            mem: Arc::clone(&mem),
            endpoint,
            joined: Arc::clone(&joined),
            sessions: Arc::clone(&sessions),
        };
        std::thread::spawn(move || {
            // A connection gets a thread only once its opening has arrived: one that sends
            // nothing costs a socket for at most `OPENING_TIMEOUT` and never keeps another out.
            let mut openings: VecDeque<Opening> = VecDeque::new();
            loop {
                // With nothing to watch the accept may block; otherwise it must not.
                let arrived = listener
                    .set_nonblocking(!openings.is_empty())
                    .and_then(|()| listener.accept());
                let mut progressed = false;
                match arrived {
                    Ok((stream, _)) => {
                        // The newest caller is the one most likely to be real: the oldest goes.
                        if openings.len() == MAX_UNPROVEN {
                            openings.pop_front();
                        }
                        openings.extend(Opening::new(stream));
                        progressed = true;
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    Err(_) => std::thread::sleep(OPENING_POLL),
                }
                openings.retain_mut(|opening| match opening.advance() {
                    Arrival::Waiting => true,
                    Arrival::Gone => false,
                    Arrival::Complete => {
                        progressed = true;
                        let (stream, message) = opening.take();
                        let (mem, terms, key) = (Arc::clone(&mem), terms.clone(), key.clone());
                        let (joined, sessions) = (Arc::clone(&joined), Arc::clone(&sessions));
                        std::thread::spawn(move || {
                            sessions.fetch_add(1, Ordering::AcqRel);
                            let served = proven(stream, &message, &key)
                                .and_then(|streams| session(streams, mem, &terms, &joined));
                            sessions.fetch_sub(1, Ordering::AcqRel);
                            if let Err(error) = served {
                                eprintln!("citadeldb-mcp: a joining process was let go: {error}");
                            }
                        });
                        false
                    }
                });
                if !progressed && !openings.is_empty() {
                    std::thread::sleep(OPENING_POLL);
                }
            }
        });
        holding
    }
}

/// A connection whose opening message is still arriving.
struct Opening {
    stream: Option<TcpStream>,
    message: Vec<u8>,
    deadline: Instant,
}

enum Arrival {
    Waiting,
    Complete,
    /// Closed, late, or not a handshake.
    Gone,
}

impl Opening {
    /// `None` when the socket cannot be watched without blocking.
    fn new(stream: TcpStream) -> Option<Self> {
        stream.set_nonblocking(true).ok()?;
        Some(Self {
            stream: Some(stream),
            message: Vec::new(),
            deadline: Instant::now() + channel::OPENING_TIMEOUT,
        })
    }

    /// Take what has arrived, never past the end of the one message a handshake opens with.
    fn advance(&mut self) -> Arrival {
        let Some(stream) = self.stream.as_mut() else {
            return Arrival::Gone;
        };
        loop {
            let wanted = match self.message.len() {
                length @ 0..2 => 2 - length,
                length => {
                    let announced =
                        usize::from(u16::from_le_bytes([self.message[0], self.message[1]]));
                    if announced > channel::MAX_HANDSHAKE_FRAME {
                        return Arrival::Gone;
                    }
                    2 + announced - length
                }
            };
            if wanted == 0 {
                return Arrival::Complete;
            }
            let mut chunk = [0u8; 2 + channel::MAX_HANDSHAKE_FRAME];
            match stream.read(&mut chunk[..wanted]) {
                Ok(0) => return Arrival::Gone,
                Ok(read) => self.message.extend_from_slice(&chunk[..read]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return if Instant::now() < self.deadline {
                        Arrival::Waiting
                    } else {
                        Arrival::Gone
                    };
                }
                Err(_) => return Arrival::Gone,
            }
        }
    }

    /// The connection and its opening message, once `advance` reported it complete.
    fn take(&mut self) -> (TcpStream, Vec<u8>) {
        let stream = self.stream.take().expect("taken once");
        (stream, self.message.split_off(2))
    }
}

/// The channel with a process whose opening message arrived.
fn proven(
    stream: TcpStream,
    opening: &[u8],
    key: &[u8; KEY_SIZE],
) -> Result<(channel::Reader, channel::Writer), String> {
    stream
        .set_nonblocking(false)
        .map_err(|error| error.to_string())?;
    channel::answer(stream, opening, key)
}

/// What every process serving one vault must agree on.
#[derive(Clone)]
pub(crate) struct Terms {
    pub region: String,
    pub allow_protected_memory_erasure: bool,
    pub tool_rate_limit_per_minute: u32,
    /// Every term, compared as one JSON line.
    pub line: String,
}

/// Sends whole lines only, so a notice from another thread never lands inside an answer.
struct Lines {
    writer: Arc<Mutex<channel::Writer>>,
    line: Vec<u8>,
}

impl Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.line.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut writer = locked(&self.writer);
        writer.write_all(&self.line)?;
        self.line.clear();
        writer.flush()
    }
}

fn session(
    (reader, writer): (channel::Reader, channel::Writer),
    mem: Arc<MemoryEngine>,
    terms: &Terms,
    joined: &Joined,
) -> Result<(), String> {
    let writer = Arc::new(Mutex::new(writer));
    let mut lines = Lines {
        writer: Arc::clone(&writer),
        line: Vec::new(),
    };
    let mut reader = BufReader::new(reader);
    let mut offered = String::new();
    reader
        .by_ref()
        .take(MAX_TERMS_BYTES)
        .read_line(&mut offered)
        .map_err(|error| error.to_string())?;
    let verdict = match difference(&terms.line, offered.trim_end()) {
        None if locked(joined).len() >= MAX_SESSIONS => {
            "too many processes already share this vault".to_string()
        }
        None => ACCEPTED.to_string(),
        Some(name) => format!("this vault is already served with a different {name}"),
    };
    writeln!(lines, "{verdict}")
        .and_then(|()| lines.flush())
        .map_err(|error| error.to_string())?;
    if verdict != ACCEPTED {
        return Err(verdict);
    }

    {
        // Under the list's lock, so a leaving holder either notifies this session or refuses it.
        let mut joined = locked(joined);
        if LEFT.load(Ordering::Acquire) {
            return Ok(());
        }
        joined.push(Arc::clone(&writer));
    }
    let served = crate::server::serve_streams_with_policy(
        &mut reader,
        &mut lines,
        mem,
        &terms.region,
        terms.allow_protected_memory_erasure,
        terms.tool_rate_limit_per_minute,
        Some(&LEFT),
    );
    locked(joined).retain(|other| !Arc::ptr_eq(other, &writer));
    if LEFT.load(Ordering::Acquire) {
        // The joined process stopped sending on notice; everything it sent is answered.
        let _ = writeln!(lines, "{DRAINED}").and_then(|()| lines.flush());
        return Ok(());
    }
    served.map_err(|error| error.to_string())
}

/// The first term two JSON lines disagree on.
fn difference(held: &str, offered: &str) -> Option<String> {
    let held: Value = serde_json::from_str(held).expect("a holder's terms are valid JSON");
    let Ok(Value::Object(offered)) = serde_json::from_str(offered) else {
        return Some("set of options".to_string());
    };
    let held = held.as_object().expect("a holder's terms are an object");
    held.iter()
        .find(|(name, value)| offered.get(*name) != Some(value))
        .map(|(name, _)| name.clone())
        .or_else(|| (offered.len() != held.len()).then(|| "set of options".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What an opening comes to within a second of polling.
    fn settled(opening: &mut Opening) -> Arrival {
        let waited = Instant::now();
        loop {
            match opening.advance() {
                Arrival::Waiting if waited.elapsed() < Duration::from_secs(1) => {
                    std::thread::sleep(OPENING_POLL);
                }
                arrival => return arrival,
            }
        }
    }

    #[test]
    fn an_opening_is_taken_whole_and_anything_else_is_let_go() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let pair = || {
            let peer = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
            (peer, Opening::new(listener.accept().unwrap().0).unwrap())
        };

        let (mut peer, mut opening) = pair();
        peer.write_all(&[3, 0, 7, 8]).unwrap();
        assert!(matches!(settled(&mut opening), Arrival::Waiting));
        peer.write_all(&[9, 1, 2]).unwrap();
        assert!(matches!(settled(&mut opening), Arrival::Complete));
        let (mut stream, message) = opening.take();
        assert_eq!(message, [7, 8, 9]);
        let mut later = [0u8; 2];
        stream.set_nonblocking(false).unwrap();
        stream.read_exact(&mut later).unwrap();
        assert_eq!(
            later,
            [1, 2],
            "bytes after the opening stay for the channel"
        );

        let (mut peer, mut opening) = pair();
        peer.write_all(&u16::MAX.to_le_bytes()).unwrap();
        assert!(
            matches!(settled(&mut opening), Arrival::Gone),
            "not a handshake"
        );

        let (peer, mut opening) = pair();
        drop(peer);
        assert!(matches!(settled(&mut opening), Arrival::Gone), "closed");

        let (mut peer, mut opening) = pair();
        peer.write_all(&[3]).unwrap();
        opening.deadline = Instant::now();
        assert!(matches!(settled(&mut opening), Arrival::Gone), "late");
    }

    #[test]
    fn terms_differ_by_the_first_named_option_or_by_their_shape() {
        let held = r#"{"embedder":"e5-large","region":"default"}"#;
        assert_eq!(difference(held, held), None);
        assert_eq!(
            difference(held, r#"{"embedder":"e5-large","region":"notes"}"#).as_deref(),
            Some("region")
        );
        assert_eq!(
            difference(held, r#"{"embedder":"e5-large"}"#).as_deref(),
            Some("region")
        );
        assert_eq!(
            difference(held, r#"{"embedder":"e5-large","region":"default","x":1}"#).as_deref(),
            Some("set of options")
        );
        assert_eq!(
            difference(held, "not json").as_deref(),
            Some("set of options")
        );
    }
}
