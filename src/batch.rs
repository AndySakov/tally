use crate::fs::Fs;
use crate::record::Op;
use crate::{Key, Table, Value};

/// Sets and deletes for [`Store::write`](crate::Store::write) to make
/// durable with one fsync and apply all or nothing, in the order added.
/// They may be of any of one store's tables.
#[derive(Debug, Default)]
pub struct Batch {
    pub(crate) ops: Vec<Op>,
    /// The store of the tables `set_in` and `delete_in` named.
    pub(crate) store: Option<u64>,
}

impl Batch {
    pub fn new() -> Batch {
        Batch::default()
    }

    /// Sets `key` of table 0, the store's own.
    pub fn set(&mut self, key: Key, value: Value) -> &mut Batch {
        self.push(Op::Set {
            table: 0,
            key,
            value,
            compressed: false,
        })
    }

    /// Deletes `key` of table 0.
    pub fn delete(&mut self, key: Key) -> &mut Batch {
        self.push(Op::Delete { table: 0, key })
    }

    /// Sets `key` of `table`. A batch with an op of a table dropped by the
    /// time it is written fails whole with `NoSuchTable`. Panics if the
    /// batch already names a table of another store.
    pub fn set_in<F: Fs>(&mut self, table: &Table<'_, F>, key: Key, value: Value) -> &mut Batch {
        self.claim(table.store_id());
        self.push(Op::Set {
            table: table.id(),
            key,
            value,
            compressed: false,
        })
    }

    /// Deletes `key` of `table`, as `set_in` sets one.
    pub fn delete_in<F: Fs>(&mut self, table: &Table<'_, F>, key: Key) -> &mut Batch {
        self.claim(table.store_id());
        self.push(Op::Delete {
            table: table.id(),
            key,
        })
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    fn push(&mut self, op: Op) -> &mut Batch {
        self.ops.push(op);
        self
    }

    fn claim(&mut self, store: u64) {
        let claimed = *self.store.get_or_insert(store);
        assert_eq!(claimed, store, "a batch of two stores' tables");
    }
}
