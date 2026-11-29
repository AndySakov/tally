//! `SyncMode::Every`'s thread, `tally-sync` (DESIGN.md, `Every(d)` timing).

use std::sync::{Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::{Inner, Writing, hold};
use crate::fs::Fs;

pub(super) struct Timer {
    interval: Duration,
    state: Mutex<State>,
    wake: Condvar,
    thread: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Default)]
struct State {
    /// When the oldest write not yet fsynced returned, if one did.
    oldest: Option<Instant>,
    stop: bool,
}

impl Timer {
    pub(super) fn new(interval: Duration) -> Timer {
        Timer {
            interval,
            state: Mutex::default(),
            wake: Condvar::new(),
            thread: Mutex::new(None),
        }
    }

    pub(super) fn started(&self, thread: JoinHandle<()>) {
        *hold(&self.thread) = Some(thread);
    }

    /// A write left bytes unsynced, under the writer lock.
    pub(super) fn unsynced(&self, _: &Writing) {
        let mut state = hold(&self.state);
        if state.oldest.is_none() {
            state.oldest = Some(Instant::now());
            self.wake.notify_one();
        }
    }

    /// Nothing is unsynced, under the writer lock.
    pub(super) fn synced(&self, _: &Writing) {
        hold(&self.state).oldest = None;
    }

    /// Waits until the oldest unsynced write is `interval` old, without a
    /// deadline while there is none. `false` once the store is closing.
    fn wait(&self) -> bool {
        let mut state = hold(&self.state);
        loop {
            if state.stop {
                return false;
            }
            let Some(oldest) = state.oldest else {
                state = self
                    .wake
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let now = Instant::now();
            let due = oldest + self.interval;
            if now >= due {
                return true;
            }
            state = self
                .wake
                .wait_timeout(state, due - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    pub(super) fn stop(&self) {
        hold(&self.state).stop = true;
        self.wake.notify_one();
        if let Some(thread) = hold(&self.thread).take() {
            let _ = thread.join();
        }
    }
}

impl<F: Fs> Inner<F> {
    /// `tally-sync`: fsyncs the active segment each time its oldest
    /// unsynced write is the interval old, until the store closes. A
    /// failure has poisoned the store, so it is logged and the next write
    /// returns `Poisoned`.
    pub(super) fn run_timer(&self) {
        let timer = self.timer.as_ref().expect("a timer of its own");
        while timer.wait() {
            let writing = self.writer();
            let synced = self.writable().and_then(|()| self.sync_active(&writing));
            timer.synced(&writing);
            drop(writing);
            if let Err(err) = synced {
                log::error!("the timed sync failed: {err}");
            }
        }
    }
}
