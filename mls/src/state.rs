//! A group and the cursor of the log this end reads, kept together in one
//! SQLite file, `DIR/mls.db`: a record is opened, and the group's advanced
//! state and the cursor committed in one transaction, before anything opened
//! from it goes on. A redelivered offset or a replayed ciphertext therefore
//! never goes on twice.
//!
//! The file also holds what waits to be posted — a commit, a Welcome, an
//! owner's reply — in one ordered queue, and the machine's live session IDs.
//! Its owner (the daemon) may keep tables of its own in it, changed in the
//! same transactions ([`Keep::transaction`]). One process holds a data
//! directory at a time: `DIR/lock`.
use crate::wire::{self, Id};
use plexus_mls_endpoint::{Endpoint, EndpointError, Member, OutgoingKind};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::{
    fs::File,
    io,
    path::Path,
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

const FILE: &str = "mls.db";
const LOCK: &str = "lock";
/// How long `State::open` waits for another process to let go of `dir`.
pub const OPEN_WAIT: Duration = Duration::from_secs(10);

/// One end's group state, in a data directory of its own.
pub struct State {
    inner: Mutex<Inner>,
    entries: Option<Box<dyn Entries>>,
    /// Woken when something is queued to post.
    queued: tokio::sync::Notify,
    _lock: File,
}

struct Inner {
    db: Connection,
    /// What `db` holds, kept in memory: it is written back after every change
    /// and read again after any failure, so the two never differ.
    endpoint: Endpoint,
}

/// An inbox entry that is not a channel record, as its owner is handed it.
pub enum Entry<'a> {
    /// It opened as an application message from a current member other
    /// than this end, and is not a channel record: the text API's.
    Opened { plaintext: &'a [u8], sender: &'a Member },
    /// It did not open: not MLS (a pairing request, `RLP1…`), a replay, or
    /// anything else the relay put there.
    Sealed(&'a [u8]),
}

/// The owner's part of taking inbox entries. Called inside the transaction
/// that keeps the entry's offset: what it changes through `Keep` commits
/// with the cursor, or (on an `Err`) nothing does and the relay delivers the
/// entry again. A redelivered offset is never handed twice.
pub trait Entries: Send + Sync + 'static {
    fn entry(&self, keep: &mut Keep<'_>, offset: u64, entry: Entry<'_>) -> io::Result<()>;
}

/// One transaction of the state: the group, the file, and the queue.
pub struct Keep<'a> {
    endpoint: &'a mut Endpoint,
    tx: &'a Transaction<'a>,
    queued: bool,
}

impl Keep<'_> {
    /// The group. A commit or Welcome it queues (`add`, `remove`,
    /// `invite_destination`) is posted in order with everything else.
    pub fn endpoint(&mut self) -> &mut Endpoint {
        self.endpoint
    }

    /// The transaction, for the owner's own tables in `mls.db`.
    pub fn transaction(&self) -> &Transaction<'_> {
        self.tx
    }

    /// Seal `plaintext` and queue it to post, after anything queued before.
    pub fn seal(&mut self, plaintext: &[u8]) -> io::Result<()> {
        self.drain()?;
        let sealed = self.endpoint.seal(plaintext).map_err(mls)?;
        self.endpoint.acknowledge(&sealed).map_err(mls)?;
        self.post(&sealed)
    }

    /// Queue bytes to post as they are, after anything queued before.
    pub fn post(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.drain()?;
        self.tx
            .execute("INSERT INTO outgoing(bytes) VALUES(?1)", [bytes])
            .map_err(storage)?;
        self.queued = true;
        Ok(())
    }

    /// Move the endpoint's own queue (commits and Welcomes) into the
    /// outgoing queue, in order. An application message left there was never
    /// posted by this crate: dropped.
    fn drain(&mut self) -> io::Result<()> {
        while let Some(out) = self.endpoint.next_outgoing().cloned() {
            if out.kind != OutgoingKind::Application {
                self.tx
                    .execute("INSERT INTO outgoing(bytes) VALUES(?1)", [&out.bytes])
                    .map_err(storage)?;
                self.queued = true;
            }
            self.endpoint.acknowledge(&out.bytes).map_err(mls)?;
        }
        Ok(())
    }
}

/// What became of one entry of the log this end reads.
pub(crate) enum Received {
    /// At or below the cursor: already kept, nothing goes on.
    Kept,
    /// Not the next offset.
    Unexpected,
    /// A channel record, opened; the cursor is at its offset.
    Opened(plexus_mls_endpoint::Opened),
    /// A commit from the group's committer, applied (an opening end only).
    Committed,
    /// None of these: passed to the owner, or passed over. The cursor
    /// passed it.
    Other,
}

fn storage(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{FILE}: {error}"))
}

fn mls(error: EndpointError) -> io::Error {
    io::Error::other(format!("MLS: {error}"))
}

/// Hold `dir` for this process, waiting up to `wait` for another to let go.
fn hold(dir: &Path, wait: Duration) -> io::Result<File> {
    let mut dirs = std::fs::DirBuilder::new();
    dirs.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut dirs, 0o700);
    dirs.create(dir)?;
    let mut options = std::fs::OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options.open(dir.join(LOCK))?;
    let until = Instant::now() + wait;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) if Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "{} is held by another process (waited {:?})",
                        dir.display(),
                        wait
                    ),
                ));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e),
        }
    }
}

fn open_db(dir: &Path) -> io::Result<Connection> {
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
         CREATE TABLE IF NOT EXISTS sessions (id BLOB PRIMARY KEY, ended BLOB);
         CREATE TABLE IF NOT EXISTS outgoing (seq INTEGER PRIMARY KEY AUTOINCREMENT, bytes BLOB NOT NULL);",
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
    /// Keep `endpoint` in `dir`: the last step of an enrolment, which is not
    /// this crate's. A member's has joined its group; a machine's has
    /// created it, or has none yet (it is paired through its inbox, by its
    /// owner's `Entries`). Refused if `dir` already holds one.
    pub fn create(dir: &Path, endpoint: &Endpoint) -> io::Result<State> {
        Self::import(dir, &endpoint.snapshot().map_err(mls)?, None, 0)
    }

    /// Keep a group another store held: `snapshot` is `Endpoint::snapshot`'s
    /// bytes (a local relay's `pairing.state`), `position` the last inbox
    /// offset that store kept, for the relay's `admission` when it knew it.
    /// The group keeps its members: nobody pairs again. Refused if `dir`
    /// already holds one.
    pub fn import(
        dir: &Path,
        snapshot: &[u8],
        admission: Option<u64>,
        position: u64,
    ) -> io::Result<State> {
        let lock = hold(dir, OPEN_WAIT)?;
        Endpoint::restore(snapshot).map_err(mls)?;
        let mut db = open_db(dir)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        let made = tx
            .execute(
                "INSERT INTO mls(id,endpoint,position,admission) VALUES(1,?1,?2,?3)
                 ON CONFLICT(id) DO NOTHING",
                params![snapshot, position as i64, admission.map(|a| a as i64)],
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
        Self::opened(dir, lock)
    }

    /// The group an enrolment left in `dir`, held for this process: a second
    /// opener waits up to [`OPEN_WAIT`], then is refused `TimedOut`. Refused
    /// `NotFound` when `dir` holds none.
    pub fn open(dir: &Path) -> io::Result<State> {
        Self::open_within(dir, OPEN_WAIT)
    }

    /// `open`, waiting up to `wait` for another process to let go of `dir`.
    pub fn open_within(dir: &Path, wait: Duration) -> io::Result<State> {
        if !dir.join(FILE).exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} holds no group: enrol this end first", dir.display()),
            ));
        }
        Self::opened(dir, hold(dir, wait)?)
    }

    fn opened(dir: &Path, lock: File) -> io::Result<State> {
        let db = open_db(dir)?;
        let endpoint = load(&db)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} holds no group: enrol this end first", dir.display()),
            )
        })?;
        let state = State {
            inner: Mutex::new(Inner { db, endpoint }),
            entries: None,
            queued: tokio::sync::Notify::new(),
            _lock: lock,
        };
        // Anything the endpoint queued before it was kept here is posted.
        state.with(|_| Ok(()))?;
        Ok(state)
    }

    /// Hand every inbox entry that is not a channel record to `entries`.
    pub fn with_entries(mut self, entries: impl Entries) -> State {
        self.entries = Some(Box::new(entries));
        self
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Change the group, the owner's tables or the queue, in one
    /// transaction. On a failure nothing is kept and the state is as it was.
    pub fn with<T>(&self, change: impl FnOnce(&mut Keep<'_>) -> io::Result<T>) -> io::Result<T> {
        let (output, queued) = self.lock().write(change, |_, _| Ok(()))?;
        if queued {
            self.queued.notify_one();
        }
        Ok(output)
    }

    /// Change the group (an enrolment, a removal) and keep it.
    pub fn update<T>(
        &self,
        change: impl FnOnce(&mut Endpoint) -> Result<T, EndpointError>,
    ) -> io::Result<T> {
        self.with(|keep| change(keep.endpoint()).map_err(mls))
    }

    /// The group's current roster, this end's own leaf and the committer's
    /// included, in leaf order: the committer (a machine) is the first.
    /// `Err` when there is no group yet.
    pub fn members(&self) -> io::Result<Vec<Member>> {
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

    pub(crate) async fn queued(&self) {
        self.queued.notified().await
    }

    /// Seal a channel record and keep the advanced ratchet before it is
    /// posted; it is posted once, by its session, or not at all.
    /// `WouldBlock` while anything waits in the queue: that is posted first,
    /// so nothing sealed after a commit reaches the log before it.
    pub(crate) fn seal(&self, plaintext: &[u8]) -> io::Result<Vec<u8>> {
        let mut inner = self.lock();
        if inner.waiting()? {
            return Err(queue_waits());
        }
        inner
            .write(
                |keep| {
                    let sealed = keep.endpoint.seal(plaintext).map_err(mls)?;
                    keep.endpoint.acknowledge(&sealed).map_err(mls)?;
                    Ok(sealed)
                },
                |_, _| Ok(()),
            )
            .map(|(sealed, _)| sealed)
    }

    /// The head of the queue: its place and its bytes.
    pub(crate) fn next_queued(&self) -> io::Result<Option<(i64, Vec<u8>)>> {
        self.lock()
            .db
            .query_row("SELECT seq,bytes FROM outgoing ORDER BY seq LIMIT 1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()
            .map_err(storage)
    }

    /// The head of the queue has been posted.
    pub(crate) fn posted(&self, seq: i64) -> io::Result<()> {
        self.lock()
            .db
            .execute("DELETE FROM outgoing WHERE seq=?1", [seq])
            .map(drop)
            .map_err(storage)
    }

    /// Take the entry at `offset`: open it (or, when `commits`, apply it as
    /// the committer's commit), hand anything else to the owner, and keep the
    /// group, the owner's changes and the cursor together.
    pub(crate) fn receive(&self, offset: u64, sealed: &[u8], commits: bool) -> io::Result<Received> {
        let mut inner = self.lock();
        let position = position_of(&inner.db)?;
        if offset <= position {
            return Ok(Received::Kept);
        }
        if offset != position + 1 {
            return Ok(Received::Unexpected);
        }
        let entries = self.entries.as_deref();
        let (received, queued) = inner.write(
            |keep| {
                // Staged in the endpoint: a refusal changes nothing in it.
                let me = keep.endpoint.signature_key();
                match keep.endpoint.open_from_at(sealed, offset) {
                    Ok(opened) if opened.plaintext.starts_with(wire::PREFIX) => {
                        Ok(Received::Opened(opened))
                    }
                    Ok(opened) => {
                        let current = keep
                            .endpoint
                            .members()
                            .is_ok_and(|m| m.contains(&opened.sender));
                        if let Some(entries) = entries
                            && current
                            && opened.sender.signature_key != me
                        {
                            entries.entry(
                                keep,
                                offset,
                                Entry::Opened {
                                    plaintext: &opened.plaintext,
                                    sender: &opened.sender,
                                },
                            )?;
                        }
                        Ok(Received::Other)
                    }
                    Err(_) if commits && keep.endpoint.apply_commit_at(sealed, offset).is_ok() => {
                        Ok(Received::Committed)
                    }
                    Err(_) => {
                        if let Some(entries) = entries {
                            entries.entry(keep, offset, Entry::Sealed(sealed))?;
                        }
                        Ok(Received::Other)
                    }
                }
            },
            |tx, _| {
                tx.execute("UPDATE mls SET position=?1 WHERE id=1", [offset as i64])
                    .map(drop)
            },
        )?;
        drop(inner);
        if queued {
            self.queued.notify_one();
        }
        Ok(received)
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
            Some(None) if inner.waiting()? => Err(queue_waits()),
            Some(None) => inner
                .write(
                    |keep| {
                        let sealed = keep
                            .endpoint
                            .seal(&wire::envelope(wire::ENDED, id, &[]))
                            .map_err(mls)?;
                        keep.endpoint.acknowledge(&sealed).map_err(mls)?;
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
                .map(|(sealed, _)| Some(sealed)),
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
    fn waiting(&self) -> io::Result<bool> {
        self.db
            .query_row("SELECT EXISTS(SELECT 1 FROM outgoing)", [], |r| r.get(0))
            .map_err(storage)
    }

    /// Run `change` inside a transaction, then keep the endpoint (its own
    /// queue moved into the outgoing one) and `also` in it. A failure
    /// anywhere commits nothing and reads the endpoint back from the file.
    /// Answers whether anything was queued.
    fn write<T>(
        &mut self,
        change: impl FnOnce(&mut Keep<'_>) -> io::Result<T>,
        also: impl FnOnce(&Transaction<'_>, &T) -> rusqlite::Result<()>,
    ) -> io::Result<(T, bool)> {
        let Inner { db, endpoint } = self;
        let result = (|| {
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(storage)?;
            let mut keep = Keep {
                endpoint,
                tx: &tx,
                queued: false,
            };
            let output = change(&mut keep)?;
            keep.drain()?;
            let queued = keep.queued;
            let snapshot = endpoint.snapshot().map_err(mls)?;
            tx.execute("UPDATE mls SET endpoint=?1 WHERE id=1", [snapshot])
                .map_err(storage)?;
            also(&tx, &output).map_err(storage)?;
            tx.commit().map_err(storage)?;
            Ok((output, queued))
        })();
        if result.is_err()
            && let Ok(Some(kept)) = load(db)
        {
            *endpoint = kept;
        }
        result
    }
}

fn queue_waits() -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, "a queued entry is posted first")
}
