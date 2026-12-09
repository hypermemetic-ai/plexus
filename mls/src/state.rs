//! A joined group and the cursor of the log this end reads, kept together in
//! one SQLite file, `DIR/mls.db`: a record is opened, and the group's advanced
//! state and the cursor committed in one transaction, before anything opened
//! from it goes on. A redelivered offset or a replayed ciphertext therefore
//! never goes on twice.
use crate::wire::Id;
use plexus_mls_endpoint::{Endpoint, EndpointError, Opened, OutgoingKind};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{
    io,
    path::Path,
    sync::{Mutex, MutexGuard},
};

const FILE: &str = "mls.db";

/// One end's group state, in a data directory of its own. One process reads
/// a data directory at a time.
pub struct State {
    inner: Mutex<Inner>,
}

struct Inner {
    db: Connection,
    /// What `db` holds, kept in memory: it is written back after every change
    /// and read again after any failure, so the two never differ.
    endpoint: Endpoint,
}

/// What became of one entry of the log this end reads.
pub(crate) enum Received {
    /// At or below the cursor: already kept, nothing goes on.
    Kept,
    /// Not the next offset.
    Unexpected,
    /// An application message, opened; the cursor is at its offset.
    Opened(Opened),
    /// A commit from the group's committer, applied (an opening end only).
    Committed,
    /// Neither: refused by MLS, a replay, this end's own, a Welcome for
    /// someone else. The cursor passed it; nothing goes on.
    Refused,
}

fn storage(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{FILE}: {error}"))
}

fn mls(error: EndpointError) -> io::Error {
    io::Error::other(format!("MLS: {error}"))
}

fn open_db(dir: &Path) -> io::Result<Connection> {
    let mut dirs = std::fs::DirBuilder::new();
    dirs.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut dirs, 0o700);
    dirs.create(dir)?;
    let file = dir.join(FILE);
    let mut options = std::fs::OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    drop(options.open(&file)?);
    let db = Connection::open(file).map_err(storage)?;
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA secure_delete=ON;
         CREATE TABLE IF NOT EXISTS mls (
             id INTEGER PRIMARY KEY CHECK(id=1), endpoint BLOB NOT NULL,
             position INTEGER NOT NULL, admission INTEGER
         );
         CREATE TABLE IF NOT EXISTS sessions (id BLOB PRIMARY KEY, ended BLOB);",
    )
    .map_err(storage)?;
    Ok(db)
}

fn load(db: &Connection) -> io::Result<Option<Endpoint>> {
    let bytes: Option<Vec<u8>> = db
        .query_row("SELECT endpoint FROM mls WHERE id=1", [], |r| r.get(0))
        .optional()
        .map_err(storage)?;
    bytes.map(|b| Endpoint::restore(&b).map_err(mls)).transpose()
}

fn position_of(db: &Connection) -> io::Result<u64> {
    db.query_row("SELECT position FROM mls WHERE id=1", [], |r| r.get::<_, i64>(0))
        .map(|p| p as u64)
        .map_err(storage)
}

impl State {
    /// Keep `endpoint`, which has joined (or, for a machine, created) its
    /// group, in `dir`: the last step of an enrolment, which is not this
    /// crate's. Refused if `dir` already holds a group.
    pub fn create(dir: &Path, endpoint: &Endpoint) -> io::Result<State> {
        endpoint.members().map_err(|_| no_group())?;
        let mut db = open_db(dir)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        let made = tx
            .execute(
                "INSERT INTO mls(id,endpoint,position) VALUES(1,?1,0) ON CONFLICT(id) DO NOTHING",
                [endpoint.snapshot().map_err(mls)?],
            )
            .map_err(storage)?;
        if made == 0 {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} already holds a group", dir.display()),
            ));
        }
        tx.commit().map_err(storage)?;
        drop(db);
        Self::open(dir)
    }

    /// The group an enrolment left in `dir`. Refused, with the reason, when
    /// there is none or it holds no joined group.
    pub fn open(dir: &Path) -> io::Result<State> {
        if !dir.join(FILE).exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} holds no group: enrol this end first", dir.display()),
            ));
        }
        let db = open_db(dir)?;
        let endpoint = load(&db)?.ok_or_else(no_group)?;
        endpoint.members().map_err(|_| no_group())?;
        Ok(State {
            inner: Mutex::new(Inner { db, endpoint }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Change the group — an enrolment, a removal — and keep it, in one
    /// transaction. On a failure nothing is kept and the state is as it was.
    pub fn update<T>(
        &self,
        change: impl FnOnce(&mut Endpoint) -> Result<T, EndpointError>,
    ) -> io::Result<T> {
        let mut inner = self.lock();
        inner.write(|endpoint| change(endpoint).map_err(mls), |_, _| Ok(()))
    }

    /// The group's current roster, this end's own leaf and the committer's
    /// included, in leaf order: the committer (a machine) is the first.
    pub fn members(&self) -> io::Result<Vec<plexus_mls_endpoint::Member>> {
        self.lock().endpoint.members().map_err(mls)
    }

    /// This end's MLS signature key: its principal is `key:<hex of it>`.
    pub fn signature_key(&self) -> [u8; 32] {
        self.lock().endpoint.signature_key()
    }

    /// The last offset of the log this end reads that it has kept.
    pub fn position(&self) -> io::Result<u64> {
        position_of(&self.lock().db)
    }

    /// Seal `plaintext` and keep the advanced ratchet before it is posted.
    /// The message is never in the endpoint's outgoing queue: an application
    /// message is posted once, by its session, or not at all.
    /// `WouldBlock` while a commit waits in the queue: it is posted first.
    pub(crate) fn seal(&self, plaintext: &[u8]) -> io::Result<Vec<u8>> {
        let mut inner = self.lock();
        if inner.endpoint.next_outgoing().is_some() {
            return Err(commit_waits());
        }
        inner.write(
            |ep| {
                let sealed = ep.seal(plaintext).map_err(mls)?;
                ep.acknowledge(&sealed).map_err(mls)?;
                Ok(sealed)
            },
            |_, _| Ok(()),
        )
    }

    /// The head of the group's outgoing queue, when it is a commit or a
    /// Welcome (an enrolment's or a removal's), for the machine to post; an
    /// application message left there by another holder of the group is
    /// dropped, never sent.
    pub(crate) fn next_commit(&self) -> io::Result<Option<Vec<u8>>> {
        loop {
            let head = self.lock().endpoint.next_outgoing().cloned();
            match head {
                None => return Ok(None),
                Some(out) if out.kind == OutgoingKind::Application => {
                    self.update(|ep| ep.acknowledge(&out.bytes))?;
                }
                Some(out) => return Ok(Some(out.bytes)),
            }
        }
    }

    /// `bytes`, the head of the outgoing queue, has been posted.
    pub(crate) fn posted(&self, bytes: &[u8]) -> io::Result<()> {
        self.update(|ep| ep.acknowledge(bytes))
    }

    /// Take the entry at `offset`: open it (or, when `commits`, apply it as
    /// the committer's commit) and keep the group and the cursor together.
    pub(crate) fn receive(&self, offset: u64, sealed: &[u8], commits: bool) -> io::Result<Received> {
        let mut inner = self.lock();
        let position = position_of(&inner.db)?;
        if offset <= position {
            return Ok(Received::Kept);
        }
        if offset != position + 1 {
            return Ok(Received::Unexpected);
        }
        inner.write(
            |endpoint| {
                // Staged in the endpoint: a refusal changes nothing in it.
                Ok(match endpoint.open_from_at(sealed, offset) {
                    Ok(opened) => Received::Opened(opened),
                    Err(_) if commits && endpoint.apply_commit_at(sealed, offset).is_ok() => {
                        Received::Committed
                    }
                    Err(_) => Received::Refused,
                })
            },
            |tx, _| {
                tx.execute("UPDATE mls SET position=?1 WHERE id=1", [offset as i64])
                    .map(drop)
            },
        )
    }

    /// The entries through `first - 1` are gone (the relay's retention): the
    /// cursor moves to `first - 1`. `None` when that is behind it already.
    pub(crate) fn gap(&self, first: u64) -> io::Result<Option<u64>> {
        let inner = self.lock();
        let position = position_of(&inner.db)?;
        let Some(last_lost) = first.checked_sub(1).filter(|l| *l >= position) else {
            return Ok(None);
        };
        inner
            .db
            .execute("UPDATE mls SET position=?1 WHERE id=1", [last_lost as i64])
            .map_err(storage)?;
        Ok(Some(last_lost))
    }

    /// The relay's admission this log belongs to: the first one seen is
    /// kept, and another is refused (a forgotten and re-accepted destination
    /// starts its logs again at one, which the group's cursor cannot follow).
    pub(crate) fn admission(&self, admission: u64) -> io::Result<bool> {
        let inner = self.lock();
        let kept: Option<i64> = inner
            .db
            .query_row("SELECT admission FROM mls WHERE id=1", [], |r| r.get(0))
            .map_err(storage)?;
        match kept {
            Some(kept) => Ok(kept as u64 == admission),
            None => {
                inner
                    .db
                    .execute("UPDATE mls SET admission=?1 WHERE id=1", [admission as i64])
                    .map_err(storage)?;
                Ok(true)
            }
        }
    }

    /// A machine's session is live: kept, so a restarted machine ends it.
    pub(crate) fn begin_session(&self, id: &Id) -> io::Result<()> {
        self.lock()
            .db
            .execute("INSERT OR IGNORE INTO sessions(id) VALUES(?1)", [&id[..]])
            .map(drop)
            .map_err(storage)
    }

    /// The sealed operation 4 that ends `id`, made once and kept, so a post
    /// whose answer was lost is retried with the identical bytes.
    pub(crate) fn end_record(&self, id: &Id) -> io::Result<Option<Vec<u8>>> {
        let mut inner = self.lock();
        let row: Option<Option<Vec<u8>>> = inner
            .db
            .query_row("SELECT ended FROM sessions WHERE id=?1", [&id[..]], |r| r.get(0))
            .optional()
            .map_err(storage)?;
        match row {
            None => Ok(None),
            Some(Some(sealed)) => Ok(Some(sealed)),
            Some(None) if inner.endpoint.next_outgoing().is_some() => Err(commit_waits()),
            Some(None) => inner
                .write(
                    |endpoint| {
                        let sealed = endpoint
                            .seal(&crate::wire::envelope(crate::wire::ENDED, id, &[]))
                            .map_err(mls)?;
                        endpoint.acknowledge(&sealed).map_err(mls)?;
                        Ok(sealed)
                    },
                    // Kept in the same transaction as the advanced ratchet.
                    |tx, sealed| {
                        tx.execute(
                            "UPDATE sessions SET ended=?1 WHERE id=?2",
                            params![sealed, &id[..]],
                        )
                        .map(drop)
                    },
                )
                .map(Some),
        }
    }

    pub(crate) fn session_ended(&self, id: &Id) -> io::Result<()> {
        self.lock()
            .db
            .execute("DELETE FROM sessions WHERE id=?1 AND ended IS NOT NULL", [&id[..]])
            .map(drop)
            .map_err(storage)
    }

    // The rows borrow the statement, which borrows the lock: collected first.
    #[allow(clippy::let_and_return)]
    pub(crate) fn live_sessions(&self) -> io::Result<Vec<Id>> {
        let inner = self.lock();
        let mut query = inner.db.prepare("SELECT id FROM sessions").map_err(storage)?;
        let ids = query
            .query_map([], |r| r.get::<_, [u8; 16]>(0))
            .map_err(storage)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage);
        ids
    }
}

impl Inner {
    /// Run `change` on the endpoint, then write it back with `also` in one
    /// transaction. A failure anywhere reads the endpoint back from the file.
    fn write<T>(
        &mut self,
        change: impl FnOnce(&mut Endpoint) -> io::Result<T>,
        also: impl FnOnce(&rusqlite::Transaction<'_>, &T) -> rusqlite::Result<()>,
    ) -> io::Result<T> {
        let result = (|| {
            let output = change(&mut self.endpoint)?;
            let snapshot = self.endpoint.snapshot().map_err(mls)?;
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(storage)?;
            tx.execute("UPDATE mls SET endpoint=?1 WHERE id=1", [snapshot])
                .map_err(storage)?;
            also(&tx, &output).map_err(storage)?;
            tx.commit().map_err(storage)?;
            Ok(output)
        })();
        if result.is_err()
            && let Ok(Some(kept)) = load(&self.db)
        {
            self.endpoint = kept;
        }
        result
    }
}

fn commit_waits() -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, "a commit waits to be posted first")
}

fn no_group() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "the data directory holds no joined group: enrol this end first",
    )
}
