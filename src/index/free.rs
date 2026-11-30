//! Which pages of `tally.index` are free.
//!
//! Every page at or past `end` is free. Below it, free pages are kept as
//! runs, and taken lowest first, so a checkpoint writes runs of pages in
//! address order. A checkpoint retires the pages it stops using under its
//! generation; they become free only when `release` says that generation
//! can no longer be read: its meta page is durable and no version from
//! before it is still live.

#![cfg_attr(not(test), allow(dead_code))]

use std::collections::BTreeMap;
use std::ops::Range;

use super::page::FIRST_DATA;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Free {
    /// Free runs below `end`, by first page, none touching another or
    /// `end`.
    runs: BTreeMap<u32, u32>,
    /// How many pages `runs` holds.
    pages: u64,
    end: u32,
    retired: BTreeMap<u64, Vec<u32>>,
}

impl Free {
    /// No page below `end` free.
    pub(super) fn new(end: u32) -> Free {
        Free {
            runs: BTreeMap::new(),
            pages: 0,
            end: end.max(FIRST_DATA),
            retired: BTreeMap::new(),
        }
    }

    /// Every page from `FIRST_DATA` to `end` that `reachable` does not
    /// name, retired under `generation`. Fails with a page named twice,
    /// or at or past `end`, or below `FIRST_DATA`.
    pub(super) fn found(
        end: u32,
        reachable: impl IntoIterator<Item = u32>,
        generation: u64,
    ) -> Result<Free, u32> {
        let end = end.max(FIRST_DATA);
        let mut used = vec![false; (end - FIRST_DATA) as usize];
        for page in reachable {
            let seen = page
                .checked_sub(FIRST_DATA)
                .and_then(|i| used.get_mut(i as usize))
                .ok_or(page)?;
            if std::mem::replace(seen, true) {
                return Err(page);
            }
        }
        let mut free = Free::new(end);
        let unused: Vec<u32> = (FIRST_DATA..end)
            .filter(|&p| !used[(p - FIRST_DATA) as usize])
            .collect();
        if !unused.is_empty() {
            free.retired.insert(generation, unused);
        }
        Ok(free)
    }

    pub(super) fn end(&self) -> u32 {
        self.end
    }

    /// The pages free below `end`, and those retired and not yet free.
    pub(super) fn counts(&self) -> (u64, u64) {
        (
            self.pages,
            self.retired.values().map(|p| p.len() as u64).sum(),
        )
    }

    /// `n` pages, as runs in address order: the lowest free first, then
    /// past `end`. `None`, taking nothing, if `end` would pass `u32::MAX`.
    pub(super) fn take(&mut self, n: u64) -> Option<Vec<Range<u32>>> {
        let past = n.saturating_sub(self.pages);
        let end = u32::try_from(u64::from(self.end) + past).ok()?;
        let mut left = n - past;
        let mut runs = Vec::new();
        while left > 0 {
            let (start, stop) = self.runs.pop_first().expect("pages counted");
            let k = left.min(u64::from(stop - start)) as u32;
            if start + k < stop {
                self.runs.insert(start + k, stop);
            }
            runs.push(start..start + k);
            left -= u64::from(k);
        }
        self.pages -= n - past;
        if past > 0 {
            runs.push(self.end..end);
            self.end = end;
        }
        Some(runs)
    }

    /// Frees `runs` again, as a checkpoint that took them and failed does.
    pub(super) fn put_back(&mut self, runs: &[Range<u32>]) {
        for run in runs {
            self.insert(run.start, run.end);
        }
    }

    /// Retires `pages` under `generation`.
    pub(super) fn retire(&mut self, generation: u64, pages: impl IntoIterator<Item = u32>) {
        self.retired.entry(generation).or_default().extend(pages);
    }

    /// Frees every page retired at `generation` or before.
    pub(super) fn release(&mut self, generation: u64) {
        let later = self.retired.split_off(&(generation + 1));
        let mut pages: Vec<u32> = std::mem::replace(&mut self.retired, later)
            .into_values()
            .flatten()
            .collect();
        pages.sort_unstable();
        let mut i = 0;
        while i < pages.len() {
            let mut j = i + 1;
            while j < pages.len() && pages[j] == pages[j - 1] + 1 {
                j += 1;
            }
            self.insert(pages[i], pages[j - 1] + 1);
            i = j;
        }
    }

    fn insert(&mut self, mut start: u32, mut stop: u32) {
        assert!(
            FIRST_DATA <= start && start < stop && stop <= self.end,
            "pages {start}..{stop} below {}",
            self.end
        );
        let n = u64::from(stop - start);
        if let Some((&s, &e)) = self.runs.range(..start).next_back() {
            assert!(e <= start, "pages {start}..{stop} freed twice");
            if e == start {
                self.runs.remove(&s);
                start = s;
            }
        }
        if let Some((&s, &e)) = self.runs.range(start..).next() {
            assert!(stop <= s, "pages {start}..{stop} freed twice");
            if s == stop {
                self.runs.remove(&s);
                stop = e;
            }
        }
        self.pages += n;
        if stop == self.end {
            self.end = start;
            self.pages -= u64::from(stop - start);
        } else {
            self.runs.insert(start, stop);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(start: u32, end: u32) -> Range<u32> {
        start..end
    }

    #[test]
    fn pages_are_taken_lowest_first_then_past_the_end() {
        let mut free = Free::new(20);
        free.retire(1, [5, 6, 7, 12, 3]);
        assert_eq!(free.counts(), (0, 5));
        free.release(0);
        assert_eq!(free.take(1), Some(vec![run(20, 21)]));
        free.release(1);
        assert_eq!(free.counts(), (5, 0));
        assert_eq!(free.take(6), Some(vec![3..4, 5..8, 12..13, 21..22]));
        assert_eq!(free.end(), 22);
        assert_eq!(free.counts(), (0, 0));
    }

    #[test]
    fn a_run_is_split_and_what_is_put_back_joins_its_neighbours() {
        let mut free = Free::new(30);
        free.retire(2, 10..20);
        free.release(5);
        assert_eq!(free.take(3), Some(vec![run(10, 13)]));
        let taken = free.take(9).unwrap();
        assert_eq!(taken, vec![13..20, 30..32]);
        free.put_back(&taken);
        assert_eq!(free.end(), 30);
        assert_eq!(free.counts(), (7, 0));
        free.put_back(&[run(10, 13)]);
        assert_eq!(free.runs, BTreeMap::from([(10, 20)]));
        assert_eq!(free.counts(), (10, 0));
    }

    #[test]
    fn freeing_the_last_pages_lowers_the_end() {
        let mut free = Free::new(10);
        free.retire(1, [8, 9]);
        free.retire(2, [7, 4]);
        free.release(1);
        assert_eq!((free.end(), free.counts()), (8, (0, 2)));
        free.release(2);
        assert_eq!((free.end(), free.counts()), (7, (1, 0)));
        assert_eq!(free.take(2), Some(vec![4..5, 7..8]));
    }

    #[test]
    fn a_page_freed_twice_is_a_bug() {
        let mut free = Free::new(10);
        free.retire(1, [4, 4]);
        assert!(std::panic::catch_unwind(move || free.release(1)).is_err());
    }

    #[test]
    fn the_free_pages_are_those_no_page_reaches() {
        let free = Free::found(10, [2, 5, 6, 9], 7).unwrap();
        assert_eq!(free.retired, BTreeMap::from([(7, vec![3, 4, 7, 8])]));
        assert_eq!(Free::found(10, [2, 5, 5], 7), Err(5));
        assert_eq!(Free::found(10, [10], 7), Err(10));
        assert_eq!(Free::found(10, [1], 7), Err(1));
        assert_eq!(Free::found(0, [], 7).unwrap(), Free::new(2));
    }

    #[test]
    fn taking_past_the_last_page_id_takes_nothing() {
        let mut free = Free::new(u32::MAX - 2);
        free.retire(1, [5]);
        free.release(1);
        assert_eq!(free.take(4), None);
        assert_eq!(free.counts(), (1, 0));
        assert_eq!(free.take(3), Some(vec![5..6, u32::MAX - 2..u32::MAX]));
    }
}
