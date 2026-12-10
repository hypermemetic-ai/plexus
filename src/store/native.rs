//! A store in a process: rusqlite, its file under `--data DIR`, in the
//! directory of the place its activation is served at.

use rusqlite::types::{self, ToSqlOutput};
use rusqlite::{Connection, ToSql, params_from_iter};

use super::{Error, Result, Row, Value, ValueRef};

static DATA: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// Where every store of this process keeps its file: `--data DIR`, read by
/// [`main`](crate::main) before the first store opens.
pub(crate) fn set_data(dir: std::path::PathBuf) {
    let _ = DATA.set(dir);
}

fn err(e: rusqlite::Error) -> Error {
    Error(e.to_string())
}

impl ToSql for Value {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(match self.as_ref() {
            ValueRef::Null => types::ValueRef::Null,
            ValueRef::Integer(i) => types::ValueRef::Integer(i),
            ValueRef::Real(r) => types::ValueRef::Real(r),
            ValueRef::Text(t) => types::ValueRef::Text(t),
            ValueRef::Blob(b) => types::ValueRef::Blob(b),
        }))
    }
}

fn value(v: types::ValueRef) -> ValueRef {
    match v {
        types::ValueRef::Null => ValueRef::Null,
        types::ValueRef::Integer(i) => ValueRef::Integer(i),
        types::ValueRef::Real(r) => ValueRef::Real(r),
        types::ValueRef::Text(t) => ValueRef::Text(t),
        types::ValueRef::Blob(b) => ValueRef::Blob(b),
    }
}

/// What every connection waits for another's lock before it says busy:
/// a held child process and its parent may open one file.
const BUSY: std::time::Duration = std::time::Duration::from_secs(5);

/// The data directory this process's stores keep their files in: `--data
/// DIR`, else the environment's `PLEXUS_DATA` (when not empty), else none,
/// and every store is in memory.
pub fn data() -> Option<std::path::PathBuf> {
    DATA.get().cloned().or_else(|| std::env::var_os("PLEXUS_DATA").filter(|d| !d.is_empty()).map(std::path::PathBuf::from))
}

/// The directory of a place's stores, under `dir`.
fn directory(dir: &std::path::Path, place: Option<&str>) -> std::path::PathBuf {
    place.map_or(dir.to_owned(), |p| dir.join(p))
}

/// Where a database is, read without opening it for writing: the store
/// named `name` of the activation served at `place` (`kiln`,
/// `studio.kiln`; none for a store claimed by no activation), its file
/// `<dir>/<place>/<name>.db`. None when there is no such file; a count of
/// 0 when it has no migrations' table. The file is opened read-only, so
/// another process may have it open, and nothing is created.
pub fn position(dir: &std::path::Path, place: Option<&str>, name: &str) -> Result<Option<super::Position>> {
    if !super::plain(name) || place.is_some_and(|p| !super::plain(p)) {
        return Err(Error(format!("not a store's place and name: {place:?} {name:?}")));
    }
    let file = directory(dir, place).join(format!("{name}.db"));
    if !file.is_file() {
        return Ok(None);
    }
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let db = Connection::open_with_flags(&file, flags).map_err(err)?;
    db.busy_timeout(BUSY).map_err(err)?;
    let table: bool = db
        .query_row("select exists (select 1 from sqlite_master where type = 'table' and name = ?1)", [super::migration::TABLE], |r| r.get(0))
        .map_err(err)?;
    if !table {
        return Ok(Some(super::Position::default()));
    }
    let mut st = db.prepare("select n, additive from plexus_migration").map_err(err)?;
    let rows = st.query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, bool>(1)?))).map_err(err)?;
    Ok(Some(super::migration::read(rows.collect::<rusqlite::Result<Vec<_>>>().map_err(err)?)))
}

pub(super) struct Db(Connection);

impl Db {
    pub(super) fn open(place: Option<&str>, name: &str, schema: &str) -> Result<Db> {
        let db = match data() {
            Some(dir) => {
                let dir = directory(&dir, place);
                std::fs::create_dir_all(&dir).map_err(|e| Error(format!("{}: {e}", dir.display())))?;
                Connection::open(dir.join(format!("{name}.db")))
            }
            None => {
                let of = place.map(|p| format!(" of {p}")).unwrap_or_default();
                eprintln!("plexus: the store {name:?}{of} is in memory and goes when the process ends (no --data DIR, no PLEXUS_DATA)");
                Connection::open_in_memory()
            }
        }
        .map_err(err)?;
        db.busy_timeout(BUSY).map_err(err)?;
        db.execute_batch(schema).map_err(|e| Error(format!("the schema: {e}")))?;
        Ok(Db(db))
    }

    /// Run one statement or more, with no parameters: a migration.
    pub(super) fn batch(&self, sql: &str) -> Result<()> {
        self.0.execute_batch(sql).map_err(err)
    }

    pub(super) fn execute(&self, sql: &str, params: &[Value]) -> Result<u64> {
        self.0.prepare_cached(sql).and_then(|mut s| s.execute(params_from_iter(params))).map(|n| n as u64).map_err(err)
    }

    pub(super) fn query(&self, sql: &str, params: &[Value], f: &mut dyn FnMut(&Row) -> Result<()>) -> Result<()> {
        let mut st = self.0.prepare_cached(sql).map_err(err)?;
        let columns = st.column_count();
        let mut rows = st.query(params_from_iter(params)).map_err(err)?;
        while let Some(row) = rows.next().map_err(err)? {
            let values = (0..columns).map(|i| row.get_ref(i).map(value)).collect::<rusqlite::Result<Vec<_>>>().map_err(err)?;
            f(&Row(&values))?;
        }
        Ok(())
    }
}
