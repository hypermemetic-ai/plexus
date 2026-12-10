//! One SQLite database per activation (feature `store`).
//!
//! An activation keeps a [`Store`] as a field, made in its `Default`, and
//! runs SQL on it: [`execute`](Store::execute), [`query`](Store::query),
//! [`query_one`](Store::query_one), [`transaction`](Store::transaction).
//! The same source is rusqlite in a process and, in a component, the import
//! `plexus:store/sql` (`wit/store.wit`): SQLite is the host's, once for
//! every activation it runs, and none of it is in the activation's wasm.
//! The database is opened at its first use, not when it is made: the
//! activation is made before [`main`](crate::main) has read where its bytes
//! go.
//!
//! The runtime decides where a name's bytes go, by the activation it
//! serves, so that one activation never opens another's database by naming
//! it. Natively a store is claimed, when its activation is served, by the
//! place it is served at (`kiln`, `studio.kiln`), and its bytes go to
//! `<DIR>/<place>/<name>.db`, DIR being `--data DIR` or the environment's
//! `PLEXUS_DATA`; with neither, to memory, said once on stderr. A store
//! that is not a field of an activation itself is claimed by none and goes
//! to `<DIR>/<name>.db`. In a component the host scopes the name by the
//! activation its worker runs (plexus-rt's `store`).

use std::cell::OnceCell;
use std::fmt;

mod packed;
pub use packed::ValueRef;
mod migration;
use migration::migrate;
pub use migration::{Migration, Position, Refused};
mod declared;
pub use declared::Declared;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use declared::declared_under;

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
use native as db;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use native::set_data;
#[cfg(not(target_arch = "wasm32"))]
pub use native::{data, position};

#[cfg(target_arch = "wasm32")]
mod wasm;
#[cfg(target_arch = "wasm32")]
use wasm as db;

/// A value SQLite keeps, as a statement's parameter.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl Value {
    pub fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Value::Null => ValueRef::Null,
            Value::Integer(i) => ValueRef::Integer(*i),
            Value::Real(r) => ValueRef::Real(*r),
            Value::Text(t) => ValueRef::Text(t.as_bytes()),
            Value::Blob(b) => ValueRef::Blob(b),
        }
    }
}

/// What SQLite refused, or a column that is not the type asked for.
#[derive(Debug, Clone, PartialEq)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// One row of a query, its columns by position, borrowed from where they
/// lie.
pub struct Row<'a>(&'a [ValueRef<'a>]);

impl Row<'_> {
    pub fn get<T: FromValue>(&self, column: usize) -> Result<T> {
        let v = self.0.get(column).ok_or_else(|| Error(format!("no column {column}")))?;
        T::from_value(*v).map_err(|e| Error(format!("column {column}: {e}")))
    }
}

/// A Rust value read out of a column.
pub trait FromValue: Sized {
    fn from_value(v: ValueRef) -> Result<Self>;
}

// Says the value's kind, not the value: formatting a float would put
// Rust's float printing into every component that stores.
fn wrong(v: ValueRef, want: &str) -> Error {
    let kind = match v {
        ValueRef::Null => "null",
        ValueRef::Integer(_) => "an integer",
        ValueRef::Real(_) => "a real",
        ValueRef::Text(_) => "text",
        ValueRef::Blob(_) => "a blob",
    };
    Error(format!("{kind} is not {want}"))
}

macro_rules! integers {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(n: $t) -> Value {
                Value::Integer(n as i64)
            }
        }
        impl FromValue for $t {
            fn from_value(v: ValueRef) -> Result<$t> {
                match v {
                    ValueRef::Integer(n) => <$t>::try_from(n).map_err(|_| wrong(v, stringify!($t))),
                    _ => Err(wrong(v, stringify!($t))),
                }
            }
        }
    )*};
}
integers!(i8, i16, i32, i64, u8, u16, u32);

impl From<bool> for Value {
    fn from(b: bool) -> Value {
        Value::Integer(b as i64)
    }
}
impl FromValue for bool {
    fn from_value(v: ValueRef) -> Result<bool> {
        i64::from_value(v).map(|n| n != 0)
    }
}
impl From<f64> for Value {
    fn from(r: f64) -> Value {
        Value::Real(r)
    }
}
impl From<f32> for Value {
    fn from(r: f32) -> Value {
        Value::Real(r as f64)
    }
}
impl FromValue for f64 {
    fn from_value(v: ValueRef) -> Result<f64> {
        match v {
            ValueRef::Real(r) => Ok(r),
            ValueRef::Integer(n) => Ok(n as f64),
            _ => Err(wrong(v, "a number")),
        }
    }
}
impl FromValue for f32 {
    fn from_value(v: ValueRef) -> Result<f32> {
        f64::from_value(v).map(|r| r as f32)
    }
}
impl From<String> for Value {
    fn from(t: String) -> Value {
        Value::Text(t)
    }
}
impl From<&str> for Value {
    fn from(t: &str) -> Value {
        Value::Text(t.into())
    }
}
impl FromValue for String {
    fn from_value(v: ValueRef) -> Result<String> {
        match v {
            ValueRef::Text(t) => String::from_utf8(t.to_vec()).map_err(|_| Error("text that is not UTF-8".into())),
            _ => Err(wrong(v, "text")),
        }
    }
}
impl From<Vec<u8>> for Value {
    fn from(b: Vec<u8>) -> Value {
        Value::Blob(b)
    }
}
impl FromValue for Vec<u8> {
    fn from_value(v: ValueRef) -> Result<Vec<u8>> {
        match v {
            ValueRef::Blob(b) => Ok(b.to_vec()),
            _ => Err(wrong(v, "a blob")),
        }
    }
}
impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(o: Option<T>) -> Value {
        o.map_or(Value::Null, Into::into)
    }
}
impl<T: FromValue> FromValue for Option<T> {
    fn from_value(v: ValueRef) -> Result<Option<T>> {
        match v {
            ValueRef::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

/// An activation's database, opened at first use with its schema run on
/// it, or its migrations applied to it.
pub struct Store {
    name: &'static str,
    schema: &'static str,
    migrations: Option<&'static [Migration]>,
    /// The database and the count it is at, or why it did not open: kept
    /// either way, so a store that did not open never opens later.
    db: OnceCell<Result<(db::Db, u32), Refused>>,
    /// The place of the activation it is a field of, once that is served.
    #[cfg(not(target_arch = "wasm32"))]
    place: OnceCell<String>,
}

/// A name a database may have: letters, digits, `_`, `-` and `.`, not
/// first. It is a file's name, so nothing in it reaches another directory.
fn plain(name: &str) -> bool {
    !name.is_empty() && !name.starts_with('.') && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

impl Store {
    /// The database named `name`, among the activation's own: the same name
    /// in another activation is another database. `schema` is run whenever
    /// it is opened, so it says `create table if not exists`. It never reads
    /// or writes the migrations' table ([`Store::migrated`]).
    pub fn open(name: &'static str, schema: &'static str) -> Store {
        Store::made(name, schema, None)
    }

    /// The database named `name`, as [`open`](Store::open) makes it, its
    /// shape said by `migrations` in order: migration 1 is the first. At
    /// its first use each the database has not had is applied, in one
    /// transaction with its count, and none twice; see [`Migration`].
    ///
    /// The count is kept in the database, in a table of the store's own,
    /// `plexus_migration (n integer primary key, additive integer not
    /// null)`, a row for each migration applied. A database with no such
    /// table is at 0, so a store that was opened with a schema and is now
    /// migrated runs its migration 1 on the tables it already has: write
    /// that one `create table if not exists`.
    pub fn migrated(name: &'static str, migrations: &'static [Migration]) -> Store {
        Store::made(name, "", Some(migrations))
    }

    fn made(name: &'static str, schema: &'static str, migrations: Option<&'static [Migration]>) -> Store {
        Store {
            name,
            schema,
            migrations,
            db: OnceCell::new(),
            #[cfg(not(target_arch = "wasm32"))]
            place: OnceCell::new(),
        }
    }

    /// Claimed by the activation served at `place`, whose field it is: what
    /// `#[activation]`'s serving calls, before any method runs. The first
    /// claim holds. It is said among the stores declared at that place
    /// (`<place>._stores`, [`Declared`]); nothing is opened.
    #[cfg(not(target_arch = "wasm32"))]
    #[doc(hidden)]
    pub fn claim(&self, place: &str) {
        let _ = self.place.set(place.to_owned());
        declared::claimed(place, self.name, self.migrations);
    }

    /// Open it, if it is not yet open: the count of migrations the database
    /// is at (0 for a store [`open`](Store::open)ed with a schema), or why it
    /// does not open. A store that did not open answers the same every
    /// later time, and every other use of it panics saying so.
    pub fn ready(&self) -> Result<u32, Refused> {
        self.opened().as_ref().map(|(_, count)| *count).map_err(Clone::clone)
    }

    fn opened(&self) -> &Result<(db::Db, u32), Refused> {
        self.db.get_or_init(|| {
            let refused = |Error(error)| Refused::Open { store: self.name.into(), error };
            if !plain(self.name) {
                return Err(refused(Error("a name is letters, digits, `_`, `-` and `.`, not first".into())));
            }
            let db = self.connect().map_err(refused)?;
            let count = match self.migrations {
                Some(migrations) => migrate(&db, self.name, migrations)?,
                None => 0,
            };
            Ok((db, count))
        })
    }

    fn db(&self) -> &db::Db {
        match self.opened() {
            Ok((db, _)) => db,
            Err(refused) => panic!("{refused}"),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn connect(&self) -> Result<db::Db> {
        db::Db::open(self.place.get().map(String::as_str), self.name, self.schema)
    }

    #[cfg(target_arch = "wasm32")]
    fn connect(&self) -> Result<db::Db> {
        db::Db::open(self.name, self.schema)
    }

    /// Run one statement; the number of rows it changed.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<u64> {
        self.db().execute(sql, params)
    }

    /// Run one statement; each row it answers, through `f`.
    pub fn query<T>(&self, sql: &str, params: &[Value], mut f: impl FnMut(&Row) -> Result<T>) -> Result<Vec<T>> {
        let mut all = Vec::new();
        self.db().query(sql, params, &mut |row| Ok(all.push(f(row)?)))?;
        Ok(all)
    }

    /// Run one statement; its first row through `f`, or none.
    pub fn query_one<T>(&self, sql: &str, params: &[Value], f: impl FnOnce(&Row) -> Result<T>) -> Result<Option<T>> {
        let mut f = Some(f);
        let mut first = None;
        self.db().query(sql, params, &mut |row| {
            if let Some(f) = f.take() {
                first = Some(f(row)?);
            }
            Ok(())
        })?;
        Ok(first)
    }

    /// Run `f` in a transaction: committed if it answers `Ok`, rolled back
    /// if not. `f` is not async, so no other call runs inside it.
    pub fn transaction<T>(&self, f: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        self.execute("begin", &[])?;
        match f(self) {
            Ok(t) => self.execute("commit", &[]).map(|_| t),
            Err(e) => {
                let _ = self.execute("rollback", &[]);
                Err(e)
            }
        }
    }
}
