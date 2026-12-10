//! A store's shape as a list of migrations, each applied once, in order,
//! counted in the database. Written once over `Db`'s `execute`, `batch` and
//! `query`, so a process and a component apply them by the same code.

use std::fmt;

use super::{Error, Result, Value, db};

/// One step of a store's shape: its SQL, and whether a store that knows
/// fewer steps may still use the database once it is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    sql: &'static str,
    additive: bool,
}

impl Migration {
    /// A step after which a store that knows fewer steps is refused the
    /// database: it drops, renames or reshapes what an older one reads.
    pub const fn new(sql: &'static str) -> Migration {
        Migration { sql, additive: false }
    }

    /// A step an older store may run beside: it only adds (a table, a
    /// column with a default, an index), so what the older one reads and
    /// writes is still there. Two versions may then use one database at
    /// once, as a held child process and its replacement do.
    pub const fn additive(sql: &'static str) -> Migration {
        Migration { sql, additive: true }
    }

    /// Its SQL: one statement or more.
    pub const fn sql(&self) -> &'static str {
        self.sql
    }

    /// Whether it was made [`additive`](Migration::additive).
    pub const fn is_additive(&self) -> bool {
        self.additive
    }
}

/// Why a store does not open.
#[derive(Debug, Clone, PartialEq)]
pub enum Refused {
    /// Migration `migration` (the first is 1) failed: it was rolled back,
    /// and the database stays at `migration - 1`.
    Failed { store: String, migration: u32, error: String },
    /// The database is at `at`, further on than the `knows` migrations the
    /// store has, and not every one beyond `knows` was additive.
    Ahead { store: String, at: u32, knows: u32 },
    /// Anything else: a name that is not plain, a directory that cannot be
    /// made, a schema SQLite refuses, a lock not had in time.
    Open { store: String, error: String },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Refused::Failed { store, migration, error } => write!(
                f,
                "the store {store:?} does not open: migration {migration} fails: {error}; the database stays at {}",
                migration - 1
            ),
            Refused::Ahead { store, at, knows } => write!(
                f,
                "the store {store:?} does not open: the database is at {at} and it knows {knows}, and not every migration beyond {knows} is additive"
            ),
            Refused::Open { store, error } => write!(f, "the store {store:?} does not open: {error}"),
        }
    }
}

impl std::error::Error for Refused {}

impl From<Refused> for Error {
    fn from(refused: Refused) -> Error {
        Error(refused.to_string())
    }
}

/// Where a database is: the count of migrations applied to it, and whether
/// each was additive.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Position {
    pub count: u32,
    /// `additive[i]` is migration `i + 1`'s.
    pub additive: Vec<bool>,
}

impl Position {
    /// Whether a store that knows `knows` migrations may open it: it is at
    /// no more than that, or every one beyond was additive.
    pub fn admits(&self, knows: u32) -> bool {
        self.count <= knows || self.additive.iter().skip(knows as usize).all(|a| *a)
    }
}

/// The table the count is kept in, a row for each migration applied.
#[cfg(not(target_arch = "wasm32"))]
pub(super) const TABLE: &str = "plexus_migration";
const CREATE: &str = "create table if not exists plexus_migration (n integer primary key, additive integer not null)";
const READ: &str = "select n, additive from plexus_migration order by n";

/// The rows of the table, as a position. A number with no row (none is
/// ever skipped by `migrate`) is said not additive.
pub(super) fn read(rows: impl IntoIterator<Item = (u32, bool)>) -> Position {
    let mut position = Position::default();
    for (n, additive) in rows {
        if n == 0 {
            continue;
        }
        if position.additive.len() < n as usize {
            position.additive.resize(n as usize, false);
        }
        position.additive[n as usize - 1] = additive;
        position.count = position.count.max(n);
    }
    position
}

fn position(db: &db::Db) -> Result<Position> {
    let mut rows = Vec::new();
    db.query(READ, &[], &mut |r| Ok(rows.push((r.get::<u32>(0)?, r.get::<bool>(1)?))))?;
    Ok(read(rows))
}

enum Step {
    At(u32),
    Applied,
}

/// Apply to `db` each of `migrations` it has not had, one transaction each
/// with its count; the count it is at after. The write lock is taken
/// (`begin immediate`) before the count is read, so two openers of one file
/// never both apply a migration; the second waits, then reads the count
/// the first left.
pub(super) fn migrate(db: &db::Db, store: &str, migrations: &[Migration]) -> Result<u32, Refused> {
    let open = |Error(error)| Refused::Open { store: store.into(), error };
    loop {
        db.execute("begin immediate", &[]).map_err(open)?;
        match step(db, store, migrations) {
            Ok(step) => {
                if let Err(e) = db.execute("commit", &[]) {
                    let _ = db.execute("rollback", &[]);
                    return Err(open(e));
                }
                if let Step::At(count) = step {
                    return Ok(count);
                }
            }
            Err(refused) => {
                let _ = db.execute("rollback", &[]);
                return Err(refused);
            }
        }
    }
}

fn step(db: &db::Db, store: &str, migrations: &[Migration]) -> Result<Step, Refused> {
    let open = |Error(error)| Refused::Open { store: store.into(), error };
    let knows = migrations.len() as u32;
    db.execute(CREATE, &[]).map_err(open)?;
    let at = position(db).map_err(open)?;
    if at.count >= knows {
        return if at.admits(knows) { Ok(Step::At(at.count)) } else { Err(Refused::Ahead { store: store.into(), at: at.count, knows }) };
    }
    let n = at.count + 1;
    let migration = migrations[at.count as usize];
    db.batch(migration.sql)
        .and_then(|()| db.execute("insert into plexus_migration (n, additive) values (?1, ?2)", &[Value::from(n), migration.additive.into()]))
        .map_err(|Error(error)| Refused::Failed { store: store.into(), migration: n, error })?;
    Ok(Step::Applied)
}
