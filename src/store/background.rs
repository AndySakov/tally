//! The store's thread, which compacts and writes the parity of sealed
//! segments, and the stalls that keep writes from outrunning compaction
//! (DESIGN.md, When it runs).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::{Inner, Stalls, hold};
use crate::fs::Fs;

/// How long a leader sleeps before writing its group while the log is past
/// `AutoCompact::slow_percent`, once per group, as LevelDB does per write.
const SLOWDOWN: Duration = Duration::from_millis(1);

#[derive(Default)]
pub(super) struct Background {
    signal: Mutex<Signal>,
    /// Signalled when compaction may be due, a sealed segment waits for
    /// its parity, or the store is closing.
    wake: Condvar,
    /// Signalled when a compaction ends, or the thread panics.
    caught_up: Condvar,
    /// Taken to join the thread when the store is dropped.
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Set when the store is dropped, for a running compaction or parity
    /// encode to stop.
    stopping: AtomicBool,
    slowed: AtomicU64,
    stopped: AtomicU64,
    stopped_nanos: AtomicU64,
}

impl Background {
    pub(super) fn started(&self, thread: JoinHandle<()>) {
        *hold(&self.thread) = Some(thread);
    }

    /// Wakes the thread to write the parity a sealed segment waits for.
    pub(super) fn protect(&self) {
        hold(&self.signal).protect = true;
        self.wake.notify_one();
    }
}

#[derive(Default)]
struct Signal {
    due: bool,
    protect: bool,
    stop: bool,
}

/// Where a compaction is, for tests that act in the middle of one.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The offsets of the copies are reserved; nothing is copied yet.
    Reserved,
    /// At each record read from the segments being cleaned, while the copy
    /// is under its temporary name.
    Copying,
    /// The copy has the segment's name; it is not in the list yet.
    Renamed,
    /// The copies are durable under the segment's name, and in the list.
    Copied,
    /// Before each run of leaves a repoint points at the copies, holding
    /// nothing, so writes go on.
    Repointing,
    /// The index points at the copies; the cleaned segments are still there.
    Repointed,
    /// The cleaned segments are out of the list; their files are still there.
    Unlisted,
    /// The parity of the sealed segment at this base is about to be written.
    Protecting(u64),
    /// A batch of `Store::retain_in` is judged and not yet committed.
    Judged,
    /// A caller holds the tables its writes dropped, whose dead bytes it
    /// has yet to add.
    Dropped,
    /// A checkpoint has frozen the index, holding nothing, and has not
    /// assigned its pages yet.
    Frozen,
}

/// Poisons the store and wakes writers waiting for compaction if the
/// thread panics: they would otherwise wait for a compaction that never
/// comes. It ends otherwise only when the store is dropped, so no write is
/// waiting.
struct Exit<'a, F: Fs>(&'a Inner<F>);

impl<F: Fs> Drop for Exit<'_, F> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.poisoned.store(true, Ordering::Release);
            log::error!(
                "the compaction thread panicked; writes are off until the store is reopened"
            );
            self.0.wake_stalled();
        }
    }
}

impl<F: Fs> Inner<F> {
    /// The store's thread: writes the parity of each sealed segment, oldest
    /// first, and compacts each time a group of writes makes it due, until
    /// the store is dropped. One parity file at a time, then a compaction if
    /// one is due, so a compaction waits for at most one.
    pub(super) fn run_in_background(&self) {
        let background = self.background.as_ref().expect("a thread of its own");
        let _exit = Exit(self);
        loop {
            let (due, protect) = {
                let mut signal = hold(&background.signal);
                while !signal.due && !signal.protect && !signal.stop {
                    signal = background
                        .wake
                        .wait(signal)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                if signal.stop {
                    return;
                }
                (
                    std::mem::take(&mut signal.due),
                    std::mem::take(&mut signal.protect),
                )
            };
            if protect {
                let more = self.protect_one(&|| self.stopping());
                let mut signal = hold(&background.signal);
                if signal.stop {
                    return;
                }
                signal.protect |= more;
            }
            if due {
                let compacting = self.compacting();
                let cleaned = self.compact_if_due(&compacting);
                drop(compacting);
                if let Ok(true) = cleaned {
                    // Writes went on meanwhile, and may have made it due again.
                    hold(&background.signal).due = true;
                }
                self.wake_stalled();
            }
        }
    }

    /// Stops the store's thread and waits for it. A compaction it is
    /// running stops if its copy has not yet taken a segment's name, and
    /// finishes otherwise. Parity it is writing stops within the MiB or
    /// chunk at hand, leaving a file the next `open` removes and writes
    /// again.
    /// Stops the store's threads, the timer's and the compaction's, and
    /// waits for them.
    pub(super) fn stop_threads(&self) {
        if let Some(timer) = &self.timer {
            timer.stop();
        }
        self.stop_background();
    }

    fn stop_background(&self) {
        let Some(background) = &self.background else {
            return;
        };
        background.stopping.store(true, Ordering::Relaxed);
        hold(&background.signal).stop = true;
        background.wake.notify_one();
        if let Some(thread) = hold(&background.thread).take() {
            // A panic there has poisoned the store and been reported.
            let _ = thread.join();
        }
    }

    /// After a group that wrote something: wakes the store's thread if
    /// compaction is due or a recount is owed, which may make it due, or,
    /// without one, compacts on this thread unless a compaction is running,
    /// then writes the parity of segments sealed meanwhile. No compaction
    /// while automatic compaction is off after a failure, or the store is
    /// poisoned: it would do nothing.
    pub(super) fn after_group(&self) {
        if let Some(auto) = self.auto_compact
            && !self.auto_failed.load(Ordering::Relaxed)
            && self.writable().is_ok()
        {
            match &self.background {
                None => {
                    if let Some(compacting) = self.try_compacting() {
                        let _ = self.compact_if_due(&compacting);
                    }
                }
                Some(background) => {
                    let (dead, len) = self.dead_and_len();
                    if auto.is_due(dead, len) || self.recount_owed.load(Ordering::Acquire) {
                        hold(&background.signal).due = true;
                        background.wake.notify_one();
                    }
                }
            }
        }
        if self.background.is_none() {
            self.protect_pending();
        }
    }

    /// Before a leader writes its group: sleeps once if the log is past
    /// `slow_percent`, then waits while it is past `stop_percent`, until
    /// compaction brings it under. Not while automatic compaction is off
    /// after a failure, or the store is poisoned: nothing would bring it
    /// under.
    pub(super) fn throttle(&self) {
        let (Some(background), Some(auto)) = (&self.background, self.auto_compact) else {
            return;
        };
        let can_catch_up =
            || !self.auto_failed.load(Ordering::Relaxed) && !self.poisoned.load(Ordering::Acquire);
        let (dead, len) = self.dead_and_len();
        if can_catch_up() && auto.slows(dead, len) {
            background.slowed.fetch_add(1, Ordering::Relaxed);
            thread::sleep(SLOWDOWN);
        }
        let stopped = || {
            let (dead, len) = self.dead_and_len();
            can_catch_up() && auto.stops(dead, len)
        };
        let mut signal = hold(&background.signal);
        if !stopped() {
            return;
        }
        background.stopped.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        while stopped() {
            signal.due = true;
            background.wake.notify_one();
            signal = background
                .caught_up
                .wait(signal)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(signal);
        let waited = started.elapsed();
        let nanos = u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX);
        background.stopped_nanos.fetch_add(nanos, Ordering::Relaxed);
        let (dead, len) = self.dead_and_len();
        log::warn!(
            "writes waited {waited:?} for compaction to catch up; the log is now {}% dead",
            u128::from(dead) * 100 / u128::from(len.max(1))
        );
    }

    /// Whether the store is being dropped.
    pub(super) fn stopping(&self) -> bool {
        self.background
            .as_ref()
            .is_some_and(|background| background.stopping.load(Ordering::Relaxed))
    }

    pub(super) fn stalls(&self) -> Stalls {
        let Some(background) = &self.background else {
            return Stalls::default();
        };
        let nanos = background.stopped_nanos.load(Ordering::Relaxed);
        Stalls {
            slowed: background.slowed.load(Ordering::Relaxed),
            stopped: background.stopped.load(Ordering::Relaxed),
            stopped_for: Duration::from_nanos(nanos),
        }
    }

    /// Wakes writers waiting for compaction to catch up, to look again.
    pub(super) fn wake_stalled(&self) {
        if let Some(background) = &self.background {
            let _signal = hold(&background.signal);
            background.caught_up.notify_all();
        }
    }

    #[cfg(test)]
    pub(super) fn between(&self, phase: Phase) {
        if let Some(between) = self.between.get() {
            between(self, phase);
        }
    }

    /// Calls `hook` at each phase of every compaction from now on.
    #[cfg(test)]
    pub(crate) fn on_phase(&self, hook: impl Fn(&Inner<F>, Phase) + Send + Sync + 'static) {
        assert!(
            self.between.set(Box::new(hook)).is_ok(),
            "one hook per store"
        );
    }

    /// Tells the store's thread to stop, as dropping the store does,
    /// without waiting for it.
    #[cfg(test)]
    pub(crate) fn ask_to_stop(&self) {
        if let Some(background) = &self.background {
            background.stopping.store(true, Ordering::Relaxed);
            hold(&background.signal).stop = true;
            background.wake.notify_one();
        }
    }

    #[cfg(test)]
    pub(crate) fn fs(&self) -> &F {
        &self.fs
    }

    /// Whether every write acknowledged so far is durable.
    #[cfg(test)]
    pub(crate) fn is_synced(&self) -> bool {
        let active = self.active();
        self.sync == crate::SyncMode::Always
            || (self.writable().is_ok() && active.synced() >= active.len())
    }

    /// Fsyncs of the log's segments that returned.
    #[cfg(test)]
    pub(crate) fn log_syncs(&self) -> u64 {
        self.log_syncs.load(Ordering::Relaxed)
    }
}
