//! The process that holds a vault serves the other `citadeldb-mcp` processes that ask for it.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use citadel::core::KEY_SIZE;
use citadel_mem::MemoryEngine;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::channel::{self, Endpoint};

/// One line of a joining process: the terms it was started with.
pub(crate) const MAX_TERMS_BYTES: u64 = 16 * 1024;
pub(crate) const ACCEPTED: &str = "accepted";
/// Tells a joined process to send nothing more: its holder is letting go of the vault.
pub(crate) const LEAVING: &str = r#"{"jsonrpc":"2.0","method":"notifications/citadel/leaving"}"#;
/// The last line of a session whose holder left in order: every request it read was answered.
pub(crate) const DRAINED: &str = r#"{"jsonrpc":"2.0","method":"notifications/citadel/drained"}"#;
const MAX_SESSIONS: usize = 32;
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
    pub fn open(db: &str, passphrase: &[u8]) -> Result<Self, String> {
        let failed = |error: io::Error| format!("share {db} with other processes: {error}");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(failed)?;
        let endpoint = Endpoint {
            port: listener.local_addr().map_err(failed)?.port(),
            salt: citadel::crypto::kdf::generate_salt(),
        };
        let key = channel::channel_key(passphrase, &endpoint.salt)?;
        endpoint.publish(db).map_err(failed)?;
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
            for stream in listener.incoming().flatten() {
                if sessions.fetch_add(1, Ordering::AcqRel) >= MAX_SESSIONS {
                    sessions.fetch_sub(1, Ordering::AcqRel);
                    continue;
                }
                let (mem, terms, key) = (Arc::clone(&mem), terms.clone(), key.clone());
                let (joined, sessions) = (Arc::clone(&joined), Arc::clone(&sessions));
                std::thread::spawn(move || {
                    if let Err(error) = session(stream, &key, mem, &terms, &joined) {
                        eprintln!("citadeldb-mcp: a joined process was let go: {error}");
                    }
                    sessions.fetch_sub(1, Ordering::AcqRel);
                });
            }
        });
        holding
    }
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
    stream: TcpStream,
    key: &[u8; KEY_SIZE],
    mem: Arc<MemoryEngine>,
    terms: &Terms,
    joined: &Joined,
) -> Result<(), String> {
    let (reader, writer) = channel::accept(stream, key)?;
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
    use super::difference;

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
