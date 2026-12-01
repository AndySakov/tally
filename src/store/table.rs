//! Named tables, as callers hold them (DESIGN.md, Tables).

use std::ops::RangeBounds;

use super::commit::{Did, Dropped, Write};
use super::transaction::{ExtractIf, Transaction, TxIter};
use super::{Inner, Iter, Snapshot};
use crate::fs::{Fs, OsFs};
use crate::{Error, Key, Value};

/// A named table of a store, from [`Store::table`](crate::Store::table):
/// a key space of its own, with the store's methods for reads and writes.
/// Each table's keys are apart from every other's and table 0's, which
/// the store's own methods read and write.
///
/// A handle: the store and the table's id. It is `Copy`, and on the real
/// file system `Send` and `Sync`. It borrows the store, which stays open
/// while it is live. A rename keeps the id, so the handle reaches the
/// table under its new name. Once the table is dropped, its reads see it
/// empty and its writes fail with `NoSuchTable`, even one that would write
/// nothing; it never reaches a table created later under the same name.
pub struct Table<'s, F: Fs = OsFs> {
    pub(super) store: &'s Inner<F>,
    pub(super) id: u32,
}

impl<F: Fs> Clone for Table<'_, F> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<F: Fs> Copy for Table<'_, F> {}

impl<'s, F: Fs> Table<'s, F> {
    /// The store's id, for a batch to tell its tables' store apart.
    pub(crate) fn store_id(&self) -> u64 {
        self.store.id
    }

    pub(crate) fn id(&self) -> u32 {
        self.id
    }

    /// The value for `key`, as [`Store::get`](crate::Store::get) reads one.
    pub fn get(&self, key: &Key) -> Result<Option<Value>, Error> {
        self.store.get_in(self.id, key)
    }

    /// Sets `key` to `value`, as [`Store::set`](crate::Store::set) does.
    pub fn set(&self, key: Key, value: Value) -> Result<(), Error> {
        self.store.set_in(self.id, key, value)
    }

    /// Deletes `key`, as [`Store::delete`](crate::Store::delete) does.
    pub fn delete(&self, key: Key) -> Result<(), Error> {
        self.store.delete_in(self.id, key)
    }

    /// The store as it is now, read in this table.
    pub fn snapshot(&self) -> Snapshot<F> {
        self.store.snapshot().table(self)
    }

    /// The live keys within `range` and their values, as of now.
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Iter<F> {
        self.snapshot().range(range)
    }

    /// Every live key and its value, as of now.
    pub fn iter(&self) -> Iter<F> {
        self.snapshot().iter()
    }

    /// The least live key and its value, as of now.
    pub fn first(&self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next().transpose()
    }

    /// The greatest live key and its value, as of now.
    pub fn last(&self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next_back().transpose()
    }

    /// Removes the least live key, as
    /// [`Store::pop_first`](crate::Store::pop_first) does.
    pub fn pop_first(&self) -> Result<Option<(Key, Value)>, Error> {
        self.store.pop(self.id, true)
    }

    /// Removes the greatest live key, as
    /// [`Store::pop_last`](crate::Store::pop_last) does.
    pub fn pop_last(&self) -> Result<Option<(Key, Value)>, Error> {
        self.store.pop(self.id, false)
    }

    /// Deletes every live key for which `keep` is false, as
    /// [`Store::retain`](crate::Store::retain) does.
    pub fn retain(&self, keep: impl FnMut(&Key, &Value) -> bool) -> Result<(), Error> {
        self.store.retain_in::<&[u8], _>(self.id, .., keep)
    }

    /// Deletes each live key within `range` for which `keep` is false, as
    /// [`Store::retain_in`](crate::Store::retain_in) does.
    pub fn retain_in<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
        keep: impl FnMut(&Key, &Value) -> bool,
    ) -> Result<(), Error> {
        self.store.retain_in(self.id, range, keep)
    }

    /// How many keys are live, exactly, as of now.
    pub fn len(&self) -> u64 {
        self.store
            .tables()
            .tree(self.id)
            .map_or(0, |tree| tree.len())
    }

    /// Whether no key is live.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A named table in a [`Transaction`], from
/// [`Transaction::table`](Transaction::table): the transaction's methods,
/// on that table. Its reads are of the transaction's snapshot, where a
/// table created since reads empty, and its writes commit with the
/// transaction's, all or nothing.
pub struct TxTable<'t, 's, F: Fs = OsFs> {
    tx: &'t mut Transaction<'s, F>,
    id: u32,
}

impl<'t, 's, F: Fs> TxTable<'t, 's, F> {
    pub(super) fn new(tx: &'t mut Transaction<'s, F>, id: u32) -> Self {
        TxTable { tx, id }
    }

    /// See [`Transaction::get`].
    pub fn get(&mut self, key: &Key) -> Result<Option<Value>, Error> {
        self.tx.get_in(self.id, key)
    }

    /// See [`Transaction::range`].
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&mut self, range: R) -> TxIter<'_, 's, F> {
        self.tx.range_in(self.id, range)
    }

    /// See [`Transaction::iter`].
    pub fn iter(&mut self) -> TxIter<'_, 's, F> {
        self.range::<&[u8], _>(..)
    }

    /// See [`Transaction::first`].
    pub fn first(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next().transpose()
    }

    /// See [`Transaction::last`].
    pub fn last(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next_back().transpose()
    }

    /// See [`Transaction::set`].
    pub fn set(&mut self, key: Key, value: Value) {
        self.tx.set_in(self.id, key, value);
    }

    /// See [`Transaction::delete`].
    pub fn delete(&mut self, key: Key) {
        self.tx.delete_in(self.id, key);
    }

    /// See [`Transaction::pop_first`].
    pub fn pop_first(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.tx.pop(self.id, true)
    }

    /// See [`Transaction::pop_last`].
    pub fn pop_last(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.tx.pop(self.id, false)
    }

    /// See [`Transaction::retain`].
    pub fn retain(&mut self, keep: impl FnMut(&Key, &Value) -> bool) -> Result<(), Error> {
        self.retain_in::<&[u8], _>(.., keep)
    }

    /// See [`Transaction::retain_in`].
    pub fn retain_in<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &mut self,
        range: R,
        keep: impl FnMut(&Key, &Value) -> bool,
    ) -> Result<(), Error> {
        self.tx.retain_table(self.id, range, keep)
    }

    /// See [`Transaction::extract_if`].
    pub fn extract_if<P: FnMut(&Key, &Value) -> bool>(
        &mut self,
        remove: P,
    ) -> ExtractIf<'_, 's, F, P> {
        self.extract_from_if::<&[u8], _, P>(.., remove)
    }

    /// See [`Transaction::extract_from_if`].
    pub fn extract_from_if<K: AsRef<[u8]>, R: RangeBounds<K>, P: FnMut(&Key, &Value) -> bool>(
        &mut self,
        range: R,
        remove: P,
    ) -> ExtractIf<'_, 's, F, P> {
        self.tx.extract_in(self.id, range, remove)
    }
}

impl<F: Fs> Inner<F> {
    pub(crate) fn table(&self, name: &[u8]) -> Result<Table<'_, F>, Error> {
        let name = Key::try_from(name)?;
        if let Some(id) = self.tables().catalog().id(name.as_bytes()) {
            return Ok(Table { store: self, id });
        }
        match self.submit(Write::Create { name })?.did {
            Did::Created(id) => Ok(Table { store: self, id }),
            _ => unreachable!("a create creates"),
        }
    }

    pub(crate) fn drop_table(&self, name: &[u8]) -> Result<(), Error> {
        let name = Key::try_from(name)?;
        if self.tables().catalog().id(name.as_bytes()).is_none() {
            return Ok(());
        }
        let Did::Dropped(dropped) = self.submit(Write::Drop { name })?.did else {
            unreachable!("a drop drops");
        };
        match dropped {
            Some(dropped) => self.count_dropped(dropped),
            None => Ok(()),
        }
    }

    /// Counts every record a dropped table's tree pointed at as dead, in
    /// each segment no recount has counted it in since, then wakes
    /// compaction if that makes it due, which waits for no other drop's
    /// count but its own. The walk takes no lock.
    pub(crate) fn count_dropped(&self, dropped: Dropped) -> Result<(), Error> {
        let segments = self.segments();
        let mut dead = vec![0u64; segments.len()];
        let walked = dropped.tree.for_each(|_, entry| {
            let after = segments.partition_point(|s| s.base <= entry.offset);
            if after > 0 && segments[after - 1].holds(entry.offset) {
                dead[after - 1] += entry.record_len();
            }
            Ok(())
        });
        if let Err(err) = walked {
            // Owed before the drop stops counting as pending, so whoever
            // waits for no pending drop finds the recount owed. The index
            // no longer holds the dropped tree, so the recount needs none
            // of its pages.
            self.owe_recount();
            drop(dropped);
            drop(self.writer_counted());
            self.after_group();
            return Err(err);
        }
        {
            let _writing = self.writer();
            for (segment, dead) in segments.iter().zip(dead) {
                if segment.recounted() <= dropped.published {
                    segment.add_dead(dead);
                }
            }
        }
        drop(dropped);
        self.after_group();
        Ok(())
    }

    /// A handle to the table with id `id`, for a test to read a snapshot
    /// of a table it holds no handle to.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn table_with_id(&self, id: u32) -> Table<'_, F> {
        Table { store: self, id }
    }

    pub(crate) fn rename_table(&self, from: &[u8], to: &[u8]) -> Result<(), Error> {
        let (from, to) = (Key::try_from(from)?, Key::try_from(to)?);
        {
            let tables = self.tables();
            let catalog = tables.catalog();
            if catalog.id(from.as_bytes()).is_none() {
                return Err(Error::NoSuchTable);
            }
            if from == to {
                return Ok(());
            }
            if catalog.id(to.as_bytes()).is_some() {
                return Err(Error::TableExists);
            }
        }
        self.submit(Write::Rename { from, to }).map(|_| ())
    }

    pub(crate) fn table_names(&self) -> Vec<Key> {
        let tables = self.tables();
        tables
            .catalog()
            .names()
            .map(|name| Key::try_from(name).expect("a name is a key"))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_send_and_sync<T: Send + Sync>() {}

    #[test]
    fn tables_are_send_and_sync_on_the_real_file_system() {
        is_send_and_sync::<Table<'static, OsFs>>();
        is_send_and_sync::<Snapshot<OsFs>>();
    }
}
