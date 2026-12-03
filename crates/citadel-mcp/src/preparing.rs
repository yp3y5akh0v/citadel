//! A server whose models are still being downloaded: the download with its retries, and what
//! a client is told meanwhile.

use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::model_cache::PullError;

/// The pause after the first failed attempt, after the second, and after every later one.
const PAUSES: [Duration; 3] = [
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(60),
];
const BYTES_PER_MB: u64 = 1024 * 1024;

/// A download that runs until it succeeds, and how it is going.
pub(crate) struct Preparation {
    /// The bytes saved so far and the bytes in total.
    progress: Box<dyn Fn() -> (u64, u64) + Send + Sync>,
    state: Mutex<State>,
    changed: Condvar,
}

enum State {
    Working,
    Waiting { reason: String, until: Instant },
    Stopped { reason: String },
    Ready,
}

impl Preparation {
    /// Run `pull` in the background, attempt after attempt, until it succeeds.
    pub(crate) fn start(
        pull: impl FnMut() -> Result<(), PullError> + Send + 'static,
        progress: impl Fn() -> (u64, u64) + Send + Sync + 'static,
    ) -> Arc<Self> {
        let preparation = Arc::new(Self::new(progress));
        let background = Arc::clone(&preparation);
        std::thread::spawn(move || background.attempt_until_ready(pull, std::thread::sleep));
        preparation
    }

    fn new(progress: impl Fn() -> (u64, u64) + Send + Sync + 'static) -> Self {
        Self {
            progress: Box::new(progress),
            state: Mutex::new(State::Working),
            changed: Condvar::new(),
        }
    }

    /// Repeat `pull` until it succeeds, pausing between attempts. Wrong content from the host
    /// is fetched once more and then ends the attempts.
    fn attempt_until_ready(
        &self,
        mut pull: impl FnMut() -> Result<(), PullError>,
        pause: impl Fn(Duration),
    ) {
        let last = PAUSES[PAUSES.len() - 1];
        let mut content_was_wrong = false;
        for wait in PAUSES.into_iter().chain(std::iter::repeat(last)) {
            let error = match pull() {
                Ok(()) => return self.set(State::Ready),
                Err(error) => error,
            };
            eprintln!("citadeldb-mcp: {error}");
            let wrong_content = matches!(error, PullError::WrongContent(_));
            let reason = error.to_string();
            if wrong_content && content_was_wrong {
                return self.set(State::Stopped { reason });
            }
            content_was_wrong |= wrong_content;
            self.set(State::Waiting {
                reason,
                until: Instant::now() + wait,
            });
            pause(wait);
            self.set(State::Working);
        }
    }

    fn set(&self, state: State) {
        *self.state() = state;
        self.changed.notify_all();
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Block until the download has succeeded.
    pub(crate) fn wait_until_ready(&self) {
        let mut state = self.state();
        while !matches!(*state, State::Ready) {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// What a tool call is answered with while the models are not there.
    pub(crate) fn notice(&self) -> String {
        let (saved, total) = (self.progress)();
        let (saved, total) = (saved / BYTES_PER_MB, total / BYTES_PER_MB);
        match &*self.state() {
            State::Working => format!(
                "Citadel is downloading its models: {saved} of {total} MB. Memory works when this \
                 finishes."
            ),
            State::Waiting { reason, until } => {
                let seconds = until
                    .saturating_duration_since(Instant::now())
                    .as_secs_f64()
                    .ceil();
                format!(
                    "Citadel could not download its models: {reason}. Next attempt in {seconds} s. \
                     {saved} of {total} MB are saved."
                )
            }
            State::Stopped { reason } => format!(
                "Citadel could not download its models: {reason}. Start a new session to try again."
            ),
            State::Ready => "Citadel has its models now. Repeat the call.".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::mpsc;

    use super::*;

    /// A preparation with 3 of 87 MB saved.
    fn preparation() -> Preparation {
        Preparation::new(|| (3 * BYTES_PER_MB + 1, 88 * BYTES_PER_MB - 1))
    }

    fn failed(reason: &str) -> Result<(), PullError> {
        Err(PullError::Failed(reason.to_string()))
    }

    fn wrong_content(reason: &str) -> Result<(), PullError> {
        Err(PullError::WrongContent(reason.to_string()))
    }

    #[test]
    fn a_failed_attempt_is_repeated_after_growing_pauses() {
        let preparation = preparation();
        assert_eq!(
            preparation.notice(),
            "Citadel is downloading its models: 3 of 87 MB. Memory works when this finishes."
        );
        let mut failures = 4;
        let pauses = RefCell::new(Vec::new());
        let notices = RefCell::new(Vec::new());

        preparation.attempt_until_ready(
            || {
                if failures == 0 {
                    return Ok(());
                }
                failures -= 1;
                failed("no route to the host")
            },
            |pause| {
                pauses.borrow_mut().push(pause.as_secs());
                notices.borrow_mut().push(preparation.notice());
            },
        );

        assert_eq!(*pauses.borrow(), [5, 30, 60, 60]);
        assert_eq!(
            notices.borrow()[1],
            "Citadel could not download its models: no route to the host. Next attempt in 30 s. \
             3 of 87 MB are saved."
        );
        preparation.wait_until_ready();
        assert_eq!(
            preparation.notice(),
            "Citadel has its models now. Repeat the call."
        );
    }

    #[test]
    fn wrong_content_is_fetched_once_more_and_then_ends_the_attempts() {
        let preparation = preparation();
        let mut answers = vec![
            wrong_content("weights failed SHA-256 verification"),
            failed("no route to the host"),
            wrong_content("weights failed SHA-256 verification"),
        ]
        .into_iter();
        let pauses = RefCell::new(Vec::new());

        preparation.attempt_until_ready(
            || answers.next().expect("the attempts ended"),
            |pause| pauses.borrow_mut().push(pause.as_secs()),
        );

        assert_eq!(*pauses.borrow(), [5, 30]);
        assert_eq!(
            preparation.notice(),
            "Citadel could not download its models: weights failed SHA-256 verification. Start a \
             new session to try again."
        );
    }

    #[test]
    fn a_started_preparation_is_awaited_until_its_pull_succeeds() {
        let (release, released) = mpsc::channel();
        let preparation = Preparation::start(
            move || {
                released.recv().unwrap();
                Ok(())
            },
            || (0, 0),
        );
        let (done, waited) = mpsc::channel();
        {
            let preparation = Arc::clone(&preparation);
            std::thread::spawn(move || {
                preparation.wait_until_ready();
                done.send(()).unwrap();
            });
        }
        assert!(waited.recv_timeout(Duration::from_millis(200)).is_err());

        release.send(()).unwrap();
        waited.recv_timeout(Duration::from_secs(5)).unwrap();
    }
}
