//! A process that meets a held vault pipes its client to the holder, and takes the vault over
//! when the holder leaves.

use std::io::{self, BufRead, BufReader, Read, Write};
#[cfg(feature = "hub")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::channel::{self, ConnectError, Endpoint};
use crate::holder::{Holding, Terms, ACCEPTED, DRAINED, LEAVING, MAX_TERMS_BYTES};
#[cfg(feature = "hub")]
use crate::preparing::Preparation;
use crate::protocol::{error_response, INTERNAL_ERROR};

/// A holder publishes its endpoint right after it takes the lock; this covers the gap between.
const ENDPOINT_WAIT: Duration = Duration::from_secs(2);
const ENDPOINT_POLL: Duration = Duration::from_millis(50);
const MAX_LINE_BYTES: u64 = 10 * 1024 * 1024;
const INTERRUPTED: &str = "the memory server stopped before answering; the call may or may not \
                           have been applied";
/// Set once the models are ready, before the preparing session's input ends: the session then
/// answers the requests it read.
#[cfg(feature = "hub")]
static PREPARED: AtomicBool = AtomicBool::new(false);

/// Where the client's lines go and where its answers come from.
struct Backend {
    input: Box<dyn Write + Send>,
    output: Box<dyn BufRead + Send>,
    /// The vault, while this process serves it itself.
    holding: Option<Holding>,
}

#[derive(Default)]
struct Client {
    state: Mutex<State>,
    attached: Condvar,
}

#[derive(Default)]
struct State {
    input: Option<Box<dyn Write + Send>>,
    /// The handshake lines the client sent, replayed to every later backend.
    handshake: Vec<String>,
    /// The id of a replayed `initialize` whose second answer the client must not see.
    replayed: Option<Value>,
    /// Every request without an answer yet: its id and its line.
    in_flight: Vec<(Value, String)>,
    /// The backend said that it answered every request it read.
    drained: bool,
    finished: bool,
}

impl State {
    fn initialize(&self) -> Option<Value> {
        let request: Value = serde_json::from_str(self.handshake.first()?).ok()?;
        request.get("id").cloned()
    }
}

impl Client {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Bring a new backend to where the client's session already is, then let lines flow to it.
    fn attach(&self, mut input: Box<dyn Write + Send>) {
        let mut state = self.state();
        let initialize = state.initialize();
        let waiting = state
            .in_flight
            .iter()
            .filter(|(id, _)| Some(id) != initialize.as_ref())
            .map(|(_, line)| line);
        let replay: String = state
            .handshake
            .iter()
            .chain(waiting)
            .map(|line| format!("{line}\n"))
            .collect();
        if input
            .write_all(replay.as_bytes())
            .and_then(|()| input.flush())
            .is_ok()
        {
            // An `initialize` still in flight was never answered: its answer belongs to the client.
            let replayed =
                initialize.filter(|id| !state.in_flight.iter().any(|(pending, _)| pending == id));
            state.replayed = replayed;
        }
        state.input = Some(input);
        self.attached.notify_all();
    }

    /// Stop the flow to a backend that ended; the ids of the requests nobody may send again.
    fn detach(&self) -> Vec<Value> {
        let mut state = self.state();
        state.input = None;
        state.replayed = None;
        // A backend that drained never read what it left unanswered.
        let unread = std::mem::take(&mut state.drained);
        let initialize = state.initialize();
        let (kept, lost): (Vec<_>, Vec<_>) = std::mem::take(&mut state.in_flight)
            .into_iter()
            .partition(|(id, line)| {
                unread
                    || Some(id) == initialize.as_ref()
                    || serde_json::from_str(line)
                        .is_ok_and(|request| crate::server::repeatable(&request))
            });
        state.in_flight = kept;
        lost.into_iter().map(|(id, _)| id).collect()
    }

    /// End the flow to the attached backend. The client's later lines wait for the next one.
    #[cfg(feature = "hub")]
    fn withhold(&self) {
        let mut state = self.state();
        while state.input.is_none() && !state.finished {
            state = self
                .attached
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.input = None;
    }
}

/// Serve this process's client through whichever process holds the vault, until the client ends.
pub(crate) fn run(
    db: &str,
    passphrase: &[u8],
    terms: &Terms,
    hold: &dyn Fn() -> Result<Option<Holding>, String>,
) -> Result<(), String> {
    serve(db, passphrase, terms, hold, |_| None)
}

/// As [`run`], for a server whose models are still being prepared: until they are ready this
/// process answers its client itself.
#[cfg(feature = "hub")]
pub(crate) fn run_preparing(
    db: &str,
    passphrase: &[u8],
    terms: &Terms,
    hold: &dyn Fn() -> Result<Option<Holding>, String>,
    preparation: &Arc<Preparation>,
) -> Result<(), String> {
    serve(db, passphrase, terms, hold, |client| {
        Some(preparing(preparation, terms, client))
    })
}

fn serve(
    db: &str,
    passphrase: &[u8],
    terms: &Terms,
    hold: &dyn Fn() -> Result<Option<Holding>, String>,
    first: impl FnOnce(&Arc<Client>) -> Option<Backend>,
) -> Result<(), String> {
    let client = Arc::new(Client::default());
    {
        let client = Arc::clone(&client);
        std::thread::spawn(move || pump_client(&client));
    }
    let mut stdout = io::stdout();
    let mut first = first(&client);
    // A process that starts without a backend of its own has just met the vault's lock.
    let mut met_lock = first.is_none();
    loop {
        let Backend {
            input,
            mut output,
            holding,
        } = match first.take() {
            Some(own) => own,
            None => backend(db, passphrase, terms, hold, met_lock)?,
        };
        met_lock = false;
        client.attach(input);
        let client_left = pump_backend(&client, &mut output, &mut stdout);
        let lost = client.detach();
        if client_left || client.state().finished {
            if let Some(holding) = holding {
                holding.leave();
            }
            return Ok(());
        }
        for id in lost {
            let answer = error_response(id, INTERNAL_ERROR, INTERRUPTED);
            if writeln!(stdout, "{answer}")
                .and_then(|()| stdout.flush())
                .is_err()
            {
                return Ok(());
            }
        }
    }
}

/// Join the holder, or become it when the vault is free.
fn backend(
    db: &str,
    passphrase: &[u8],
    terms: &Terms,
    hold: &dyn Fn() -> Result<Option<Holding>, String>,
    met_lock: bool,
) -> Result<Backend, String> {
    let deadline = Instant::now() + ENDPOINT_WAIT;
    let mut locked = met_lock;
    loop {
        if !locked {
            if let Some(holding) = hold()? {
                return Ok(local(holding, terms));
            }
        }
        locked = false;
        if let Some(endpoint) = Endpoint::read(db, passphrase)? {
            match channel::connect(endpoint.port, &endpoint.key) {
                Ok((reader, writer)) => {
                    let backend = remote(reader, writer, terms)?;
                    eprintln!("citadeldb-mcp: joined the process that serves {db}");
                    return Ok(backend);
                }
                Err(ConnectError::Refused(reason)) => return Err(reason),
                Err(ConnectError::Unreachable) => {}
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "open database {db}: {}",
                citadel::Error::DatabaseLocked
            ));
        }
        std::thread::sleep(ENDPOINT_POLL);
    }
}

fn remote(
    reader: channel::Reader,
    mut writer: channel::Writer,
    terms: &Terms,
) -> Result<Backend, String> {
    let failed = |error: io::Error| format!("join the process serving this vault: {error}");
    writeln!(writer, "{}", terms.line)
        .and_then(|()| writer.flush())
        .map_err(failed)?;
    let mut reader = BufReader::new(reader);
    let mut verdict = String::new();
    reader
        .by_ref()
        .take(MAX_TERMS_BYTES)
        .read_line(&mut verdict)
        .map_err(failed)?;
    match verdict.trim_end() {
        ACCEPTED => {}
        "" => return Err("the process serving this vault closed the channel".to_string()),
        refusal => return Err(refusal.to_string()),
    }
    Ok(Backend {
        input: Box::new(writer),
        output: Box::new(reader),
        holding: None,
    })
}

/// This process's own engine, reached through pipes so that it looks like any other backend.
fn local(holding: Holding, terms: &Terms) -> Backend {
    let (requests, input) = io::pipe().expect("create a pipe");
    let (output, mut answers) = io::pipe().expect("create a pipe");
    let mem = Arc::clone(&holding.mem);
    let terms = terms.clone();
    std::thread::spawn(move || {
        let _ = crate::server::serve_streams_with_policy(
            &mut BufReader::new(requests),
            &mut answers,
            mem,
            &terms.region,
            terms.allow_protected_memory_erasure,
            terms.tool_rate_limit_per_minute,
            None,
        );
    });
    Backend {
        input: Box::new(input),
        output: Box::new(BufReader::new(output)),
        holding: Some(holding),
    }
}

/// This process answering its client while the models are prepared. It ends once they are
/// ready, with every request it read answered.
#[cfg(feature = "hub")]
fn preparing(preparation: &Arc<Preparation>, terms: &Terms, client: &Arc<Client>) -> Backend {
    let (requests, input) = io::pipe().expect("create a pipe");
    let (output, mut answers) = io::pipe().expect("create a pipe");
    let tool_rate_limit_per_minute = terms.tool_rate_limit_per_minute;
    {
        let preparation = Arc::clone(preparation);
        std::thread::spawn(move || {
            let _ = crate::server::serve_preparing_streams(
                &mut BufReader::new(requests),
                &mut answers,
                tool_rate_limit_per_minute,
                &PREPARED,
                &|| preparation.notice(),
            );
        });
    }
    let (preparation, client) = (Arc::clone(preparation), Arc::clone(client));
    std::thread::spawn(move || {
        preparation.wait_until_ready();
        PREPARED.store(true, Ordering::Release);
        client.withhold();
    });
    Backend {
        input: Box::new(input),
        output: Box::new(BufReader::new(output)),
        holding: None,
    }
}

/// Hand each client line to the attached backend, remembering what a later backend must receive.
fn pump_client(client: &Client) {
    let stdin = io::stdin();
    let mut stdin = stdin.lock();
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = stdin
            .by_ref()
            .take(MAX_LINE_BYTES + 1)
            .read_until(b'\n', &mut line);
        if !matches!(read, Ok(count) if count > 0) || !line.ends_with(b"\n") {
            break;
        }
        let Ok(text) = std::str::from_utf8(&line) else {
            break;
        };
        deliver(client, text.trim_end());
    }
    let mut state = client.state();
    state.finished = true;
    state.input = None;
    // A thread that waits for a backend to be attached learns that none will be.
    client.attached.notify_all();
}

fn deliver(client: &Client, text: &str) {
    let message: Option<Value> = serde_json::from_str(text).ok();
    let method = message
        .as_ref()
        .and_then(|message| message.get("method"))
        .and_then(Value::as_str);
    let id = message
        .as_ref()
        .and_then(|message| message.get("id"))
        .cloned();

    let mut state = client.state();
    while state.input.is_none() {
        state = client
            .attached
            .wait(state)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }
    // Recorded before the write: a line the backend never received reaches the next one.
    match (method, &id) {
        (Some("initialize"), Some(_)) => state.handshake = vec![text.to_string()],
        (Some("notifications/initialized"), None) if state.handshake.len() == 1 => {
            state.handshake.push(text.to_string());
        }
        _ => {}
    }
    if method.is_some() {
        if let Some(id) = id {
            state.in_flight.push((id, text.to_string()));
        }
    }
    let input = state.input.as_mut().expect("a backend is attached");
    // A failed write leaves the request in flight; the backend's end settles it.
    let _ = input
        .write_all(text.as_bytes())
        .and_then(|()| input.write_all(b"\n"))
        .and_then(|()| input.flush());
}

/// Pass a backend's answers to the client until the backend ends; `true` when the client left.
fn pump_backend(client: &Client, output: &mut dyn BufRead, stdout: &mut impl Write) -> bool {
    let mut line = String::new();
    loop {
        line.clear();
        if !matches!(output.read_line(&mut line), Ok(count) if count > 0) {
            return false;
        }
        if line.trim_end() == LEAVING {
            // Ending this side lets the holder finish with everything it was sent.
            client.state().input = None;
            continue;
        }
        if line.trim_end() == DRAINED {
            client.state().drained = true;
            eprintln!("citadeldb-mcp: the process that served this vault left in order");
            continue;
        }
        let answered = serde_json::from_str::<Value>(&line)
            .ok()
            .filter(|message| message.get("method").is_none())
            .and_then(|message| message.get("id").cloned());
        if let Some(id) = answered {
            let mut state = client.state();
            if state.replayed.as_ref() == Some(&id) {
                state.replayed = None;
                continue;
            }
            state.in_flight.retain(|(pending, _)| *pending != id);
        }
        if stdout
            .write_all(line.as_bytes())
            .and_then(|()| stdout.flush())
            .is_err()
        {
            return true;
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const INITIALIZE: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#;
    const INITIALIZED: &str = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
    const RECALL: &str = r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"mem_recall","arguments":{"query":"q"}}}"#;
    const FORGET: &str = r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"mem_forget","arguments":{"ids":[1]}}}"#;
    const REMEMBER: &str = r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"mem_remember","arguments":{"text":"t"}}}"#;

    #[derive(Clone, Default)]
    struct Sent(Arc<Mutex<Vec<u8>>>);

    impl Sent {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for Sent {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A client whose backend received `lines`.
    fn client(lines: &[&str]) -> (Client, Sent) {
        let client = Client::default();
        let sent = Sent::default();
        client.attach(Box::new(sent.clone()));
        for line in lines {
            deliver(&client, line);
        }
        (client, sent)
    }

    fn passed_on(client: &Client, answers: &str) -> String {
        let mut stdout = Vec::new();
        assert!(!pump_backend(client, &mut answers.as_bytes(), &mut stdout));
        String::from_utf8(stdout).unwrap()
    }

    #[cfg(feature = "hub")]
    #[test]
    fn the_preparing_backend_answers_until_the_download_succeeds_and_loses_no_request() {
        let (release, released) = std::sync::mpsc::channel();
        let preparation = Preparation::start(
            move || {
                released.recv().unwrap();
                Ok(())
            },
            || (0, 0),
        );
        let terms = Terms {
            region: "default".to_string(),
            allow_protected_memory_erasure: false,
            tool_rate_limit_per_minute: 120,
            line: String::new(),
        };
        let client = Arc::new(Client::default());
        // A handshake the real session loop accepts.
        let handshake = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}"#;

        let Backend {
            input, mut output, ..
        } = preparing(&preparation, &terms, &client);
        client.attach(input);
        for line in [handshake, INITIALIZED, RECALL] {
            deliver(&client, line);
        }
        let (ended, pumped) = std::sync::mpsc::channel();
        {
            let client = Arc::clone(&client);
            std::thread::spawn(move || {
                let mut stdout = Vec::new();
                let client_left = pump_backend(&client, &mut output, &mut stdout);
                let _ = ended.send((client_left, String::from_utf8(stdout).unwrap()));
            });
        }
        release.send(()).unwrap();
        let (client_left, answers) = pumped
            .recv_timeout(Duration::from_secs(10))
            .expect("the preparing backend never ended");

        assert!(!client_left);
        let answers: Vec<Value> = answers
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(answers.len(), 2, "{answers:?}");
        assert_eq!(answers[0]["id"], 1);
        assert!(answers[0]["result"]["protocolVersion"].is_string());
        assert_eq!(answers[1]["id"], 7);
        assert_eq!(answers[1]["result"]["isError"], true);
        assert!(answers[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Citadel "));

        assert!(client.detach().is_empty());
        let later = {
            let client = Arc::clone(&client);
            std::thread::spawn(move || deliver(&client, FORGET))
        };
        let next = Sent::default();
        client.attach(Box::new(next.clone()));
        later.join().unwrap();
        assert_eq!(
            next.text(),
            format!("{handshake}\n{INITIALIZED}\n{FORGET}\n"),
            "the engine gets the handshake again and the line that waited for it"
        );
    }

    #[test]
    fn a_backend_that_stops_without_notice_loses_only_the_calls_unsafe_to_repeat() {
        let (client, _) = client(&[INITIALIZE, RECALL, FORGET, REMEMBER]);

        assert_eq!(
            client.detach(),
            [json!(9)],
            "a remember without a key is not repeatable"
        );
        let next = Sent::default();
        client.attach(Box::new(next.clone()));
        assert_eq!(
            next.text(),
            format!("{INITIALIZE}\n{RECALL}\n{FORGET}\n"),
            "the open handshake, the recall and the idempotent call go to the next backend"
        );
    }

    #[test]
    fn a_backend_that_drained_leaves_every_unanswered_call_to_the_next_one() {
        let (client, _) = client(&[INITIALIZE, INITIALIZED, RECALL, FORGET]);
        let first = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n";
        assert_eq!(passed_on(&client, &format!("{first}{DRAINED}\n")), first);

        assert!(client.detach().is_empty());
        let next = Sent::default();
        client.attach(Box::new(next.clone()));
        assert_eq!(
            next.text(),
            format!("{INITIALIZE}\n{INITIALIZED}\n{RECALL}\n{FORGET}\n")
        );

        let second = "{\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{}}\n";
        assert_eq!(
            passed_on(&client, &format!("{first}{second}")),
            second,
            "the replayed handshake's second answer stays hidden"
        );
    }

    #[test]
    fn a_handshake_still_in_flight_is_replayed_and_its_answer_reaches_the_client() {
        let (client, _) = client(&[INITIALIZE]);
        assert!(client.detach().is_empty());

        client.attach(Box::new(Sent::default()));
        let answer = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n";
        assert_eq!(passed_on(&client, answer), answer);
        assert!(client.state().in_flight.is_empty());
    }
}
