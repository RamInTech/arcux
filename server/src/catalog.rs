//! The node's catalog: the tables it knows, by id and by name.
//!
//! PD allocates each table's numeric id. A table's keys are stored under the 4-byte big-endian id,
//! so table `id` owns exactly `[be32(id), be32(id + 1))`, and one region serves one table.
//!
//! Table `0` is `default`, used when a request names no table. Its id is fixed, so it exists even
//! on a node that has never reached PD.
//!
//! PD is the authority. A node learns the catalog from PD's assignment (see `AppState::reconcile`)
//! and does not persist it.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

pub(crate) use arcux_pd::{
    strip_table_prefix, table_id_of, table_key, table_range, TableId,
    DEFAULT_TABLE_ID, DEFAULT_TABLE_NAME,
};

use crate::multiraft::Regime;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub id: TableId,
    pub name: String,
    pub regime: Regime,
}

impl Table {
    /// The built-in table an omitted name resolves to. Always CP.
    pub fn default_table() -> Table {
        Table { id: DEFAULT_TABLE_ID, name: DEFAULT_TABLE_NAME.to_string(), regime: Regime::Cp }
    }
}

/// An immutable snapshot of the catalog, so requests can use it without holding a lock.
pub struct Tables {
    by_name: HashMap<String, TableId>,
    by_id: BTreeMap<TableId, Table>,
}

impl Tables {
    /// Just `default`: what a node knows before PD answers.
    pub fn bootstrap() -> Tables {
        Tables::from(vec![Table::default_table()])
    }

    /// Build from a table set, adding `default` if absent so an omitted name always resolves.
    pub fn from(tables: Vec<Table>) -> Tables {
        let mut by_id = BTreeMap::new();
        for t in tables {
            by_id.insert(t.id, t);
        }
        by_id.entry(DEFAULT_TABLE_ID).or_insert_with(Table::default_table);
        let by_name = by_id.values().map(|t| (t.name.clone(), t.id)).collect();
        Tables { by_name, by_id }
    }

    /// The id for a request's table name. An empty name means `default`.
    pub fn id_of(&self, name: &str) -> Option<TableId> {
        if name.is_empty() {
            return Some(DEFAULT_TABLE_ID);
        }
        self.by_name.get(name).copied()
    }

    pub fn get(&self, id: TableId) -> Option<&Table> {
        self.by_id.get(&id)
    }

    /// The named table's regime, or `None` if this node doesn't know the table.
    pub fn regime_of(&self, name: &str) -> Option<Regime> {
        self.id_of(name).and_then(|id| self.get(id)).map(|t| t.regime)
    }

    /// Every table in id order, which is also keyspace order.
    pub fn list(&self) -> Vec<Table> {
        self.by_id.values().cloned().collect()
    }

    /// Render a stored key as `name/key` for logs and errors. An unknown id prints as `#id`.
    pub fn render_key(&self, stored_key: &[u8]) -> String {
        let id = table_id_of(stored_key);
        let name = match self.get(id) {
            Some(t) => t.name.clone(),
            None => format!("#{id}"),
        };
        format!("{name}/{}", String::from_utf8_lossy(strip_table_prefix(stored_key)))
    }
}

/// The node's live catalog, replaced as a whole on each update. Readers hold the lock only to clone
/// an `Arc`, so no lock is ever held across an `.await`.
pub struct Catalog {
    current: RwLock<Arc<Tables>>,
}

impl Catalog {
    pub fn bootstrap() -> Arc<Catalog> {
        Arc::new(Catalog { current: RwLock::new(Arc::new(Tables::bootstrap())) })
    }

    pub fn snapshot(&self) -> Arc<Tables> {
        self.current.read().expect("catalog poisoned").clone()
    }

    /// Replace the whole catalog with PD's table list. Tables missing from it are dropped.
    pub fn install(&self, tables: Vec<Table>) {
        *self.current.write().expect("catalog poisoned") = Arc::new(Tables::from(tables));
    }

    /// Add one table that this node just created, so it can serve it before PD's next assignment.
    /// Replaces any table with the same id or name.
    pub fn insert(&self, table: Table) {
        // Hold the lock throughout, or a concurrent `install` could be undone.
        let mut current = self.current.write().expect("catalog poisoned");
        let mut tables = current.list();
        tables.retain(|t| t.id != table.id && t.name != table.name);
        tables.push(table);
        *current = Arc::new(Tables::from(tables));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_catalog_resolves_only_the_default_table() {
        let tables = Tables::bootstrap();
        assert_eq!(tables.id_of(""), Some(DEFAULT_TABLE_ID), "an omitted name is `default`");
        assert_eq!(tables.id_of(DEFAULT_TABLE_NAME), Some(DEFAULT_TABLE_ID));
        assert_eq!(tables.id_of("orders"), None, "an undeclared table does not resolve");
        assert_eq!(tables.list().len(), 1);
    }

    #[test]
    fn installing_from_pd_always_keeps_a_default_table() {
        let tables = Tables::from(vec![Table {
            id: 1,
            name: "orders".into(),
            regime: Regime::Ap,
        }]);
        assert_eq!(tables.id_of(""), Some(DEFAULT_TABLE_ID));
        assert_eq!(tables.id_of("orders"), Some(1));
        assert_eq!(tables.list().len(), 2, "default is added back");
    }

    #[test]
    fn a_stored_key_renders_as_table_slash_key() {
        let tables =
            Tables::from(vec![Table { id: 1, name: "orders".into(), regime: Regime::Cp }]);
        assert_eq!(tables.render_key(&table_key(1, b"o1")), "orders/o1");
        assert_eq!(tables.render_key(&table_key(0, b"k")), "default/k");
        // An id this node has not learned yet.
        assert_eq!(tables.render_key(&table_key(42, b"k")), "#42/k");
    }

    #[test]
    fn install_replaces_and_insert_adds() {
        let catalog = Catalog::bootstrap();
        catalog.install(vec![Table { id: 1, name: "a".into(), regime: Regime::Cp }]);
        assert_eq!(catalog.snapshot().id_of("a"), Some(1));

        catalog.insert(Table { id: 2, name: "b".into(), regime: Regime::Ap });
        let tables = catalog.snapshot();
        assert_eq!(tables.id_of("a"), Some(1), "insert keeps what was there");
        assert_eq!(tables.id_of("b"), Some(2));

        catalog.install(vec![Table { id: 3, name: "c".into(), regime: Regime::Cp }]);
        let tables = catalog.snapshot();
        assert_eq!(tables.id_of("a"), None, "install replaces wholesale — PD is authoritative");
        assert_eq!(tables.id_of("c"), Some(3));
    }
}
