//! A katzenqt1 client's state on disk: one redb file, with a record per conversation and its
//! lines kept one by one, and the files lines and uploads carry beside it. A step's changes are
//! saved in one transaction, synced to disk before [`Store::commit`] returns.
//!
//! Given a key, the store keeps the database in memory instead, and after every commit seals the
//! whole of it into one file, `state.sealed`; each file beside it is sealed whole too. Nothing of
//! what they hold can be read without the key.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::protocols::katzenqt1::engine::*;
use crate::protocols::katzenqt1::wire::Tally;
use crate::protocols::katzenqt1::member::trace;
use crate::transport::Secret;
use redb::{Database, Durability, ReadableTable, TableDefinition};
use serde_json::{Value, json};

use crate::protocols::katzenqt1::client::exec::Files;
use crate::protocols::katzenqt1::client::sealed_file::{
    Backend, SealedFile, Unopened, is_sealed, open_file, seal_file, write_in_place_at,
};
use crate::protocols::katzenqt1::client::state_dir::StateDir;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const RECORDS: TableDefinition<&str, &[u8]> = TableDefinition::new("records");
const LINES: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("lines");
const VERSION: &[u8] = &[1];

#[derive(Debug)]
pub enum StoreError {
    /// The state is sealed, and not with the key given, or none was given; or it was changed.
    Locked,
    /// The state is not sealed, or not all of it, but a key was given: [`Store::reseal`] seals it.
    Unsealed,
    Other(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Locked => f.write_str("store: sealed with another key, or changed"),
            StoreError::Unsealed => f.write_str("store: not sealed"),
            StoreError::Other(x) => write!(f, "store: {x}"),
        }
    }
}

impl std::error::Error for StoreError {}

fn e(x: impl std::fmt::Display) -> StoreError {
    StoreError::Other(x.to_string())
}

const PLAIN: &str = "state.redb";
const SEALED: &str = "state.sealed";
/// Left while [`Store::reseal`] is sealing a state, so that one cut short is finished.
const SEALING: &str = ".sealing";

pub type Result<T> = std::result::Result<T, StoreError>;

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Leave syncing to the system: for tests only, since a crash may then lose what was
    /// committed.
    pub no_sync: bool,
    /// The key of 32 bytes that seals the state, if it is sealed.
    pub key: Option<Secret>,
}

/// The state, kept in a directory held open: once it is opened, every file of the state is
/// reached through the directory's descriptor, not by a path.
pub struct Store {
    dir: StateDir,
    db: Database,
    opts: Options,
    /// Each conversation's record as last saved, so that one unchanged is not written.
    saved: HashMap<ChatId, Vec<u8>>,
    /// The database, when the state is sealed.
    sealed: Option<Arc<SealedFile>>,
    /// Held while the store is open, as redb holds its file when the state is not sealed: one
    /// store at a time.
    _lock: Option<std::fs::File>,
}

fn h(b: &[u8]) -> Value {
    Value::String(hex::encode(b))
}

fn oh<B: AsRef<[u8]>>(b: &Option<B>) -> Value {
    b.as_ref().map_or(Value::Null, |b| h(b.as_ref()))
}

fn chat_json(c: &Chat) -> Value {
    json!({
        "id": c.id, "name": c.name, "write_cap": h(&c.write_cap), "next_write": h(&c.next_write),
        "group": c.group.as_ref().map(trace::group),
        "cursors": c.cursors.iter().map(|(k, v)| json!([h(k), h(v)])).collect::<Vec<_>>(),
        "names": c.names.iter().map(|(k, v)| json!([h(k), v])).collect::<Vec<_>>(),
        "jobs": c.jobs.iter().map(|j| json!({
            "id": j.id, "token": j.token, "index": oh(&j.index), "box": h(&j.box_), "line": j.line, "packed": j.packed,
            "upload": j.upload.as_ref().map(|u| json!({"file": u.file, "box_size": u.box_size, "total": u.total,
                "write_cap": h(&u.write_cap), "sent": u.sent, "next": h(&u.next)})),
        })).collect::<Vec<_>>(),
        "joining": c.joining.as_ref().map(joining_json),
        "inducting": c.inducting.as_ref().map(|i| json!({"voucher": h(&i.voucher), "payload": oh(&i.payload),
            "voucher_write_cap": h(&i.voucher_write_cap), "box1": h(&i.box1), "sealing": i.sealing,
            "sealed": i.sealed.as_ref().map(|s| json!({"name": s.name, "mutated_read_cap": h(&s.mutated_read_cap), "reply": h(&s.reply), "version": s.version}))})),
        "next_id": c.next_id,
        "downloads": c.downloads.iter().map(|d| json!({"stream": h(&d.stream), "index": h(&d.index), "next": h(&d.next),
            "read_cap": h(&d.read_cap), "total": d.total})).collect::<Vec<_>>(),
    })
}

fn joining_json(j: &Joining) -> Value {
    json!({"code": j.code, "secret_key": h(&j.secret_key), "voucher_read_cap": h(&j.voucher_read_cap),
        "box1": h(&j.box1), "version": j.version, "earlier": j.earlier.iter().map(joining_json).collect::<Vec<_>>()})
}

/// State saved before there were earlier vouchers has none.
fn joining_of(jn: &Value) -> Result<Joining> {
    Ok(Joining {
        code: text(&jn["code"])?,
        secret_key: secret(&jn["secret_key"])?,
        voucher_read_cap: secret(&jn["voucher_read_cap"])?,
        box1: bytes(&jn["box1"])?,
        version: jn["version"].as_u64().unwrap_or(1) as u8,
        earlier: match jn.get("earlier") {
            Some(e) if !e.is_null() => list(e)?.iter().map(joining_of).collect::<Result<_>>()?,
            _ => Vec::new(),
        },
    })
}

fn line_json(l: &Line) -> Value {
    json!({
        "id": l.id, "sender": h(&l.sender), "index": h(&l.index), "text": l.text,
        "notice": l.notice.as_ref().map(|n| json!({"kind": n.kind.code(), "args": n.args})),
        "status": matches!(l.status, Status::Pending), "idx64": l.idx64, "time": l.time,
        "attachment": l.attachment.as_ref().map(|a| json!({"name": a.name, "filetype": a.filetype, "size": a.size, "file": a.file})),
        "tally": l.tally.as_ref().map(|t| json!({"kind": t.kind, "body": h(&t.to_body())})),
    })
}

fn bytes(j: &Value) -> Result<Vec<u8>> {
    hex::decode(j.as_str().ok_or_else(|| e("not a string"))?).map_err(e)
}

fn secret(j: &Value) -> Result<Secret> {
    bytes(j).map(Secret::from)
}

fn opt_secret(j: &Value) -> Result<Option<Secret>> {
    Ok(opt_bytes(j)?.map(Secret::from))
}

fn opt_bytes(j: &Value) -> Result<Option<Vec<u8>>> {
    if j.is_null() {
        Ok(None)
    } else {
        bytes(j).map(Some)
    }
}

fn num(j: &Value) -> Result<usize> {
    j.as_u64()
        .map(|n| n as usize)
        .ok_or_else(|| e(format!("not a number: {j}")))
}

fn opt_num(j: &Value) -> Result<Option<usize>> {
    if j.is_null() {
        Ok(None)
    } else {
        num(j).map(Some)
    }
}

fn text(j: &Value) -> Result<String> {
    j.as_str()
        .map(String::from)
        .ok_or_else(|| e("not a string"))
}

fn list(j: &Value) -> Result<&Vec<Value>> {
    j.as_array().ok_or_else(|| e("not a list"))
}

fn chat_of(j: &Value) -> Result<Chat> {
    let mut c = Chat {
        id: text(&j["id"])?,
        name: text(&j["name"])?,
        write_cap: secret(&j["write_cap"])?,
        next_write: bytes(&j["next_write"])?,
        next_id: num(&j["next_id"])?,
        ..Chat::default()
    };
    if !j["group"].is_null() {
        c.group = Some(trace::read_group(&j["group"]).map_err(e)?);
    }
    for p in list(&j["cursors"])? {
        c.cursors.insert(bytes(&p[0])?, bytes(&p[1])?);
    }
    for p in list(&j["names"])? {
        c.names.insert(bytes(&p[0])?, text(&p[1])?);
    }
    for x in list(&j["jobs"])? {
        let u = &x["upload"];
        c.jobs.push(Job {
            id: num(&x["id"])?,
            token: opt_num(&x["token"])?,
            index: opt_bytes(&x["index"])?,
            box_: bytes(&x["box"])?,
            line: opt_num(&x["line"])?,
            packed: match &x["packed"] {
                Value::Null => Vec::new(),
                p => list(p)?.iter().map(num).collect::<Result<_>>()?,
            },
            upload: if u.is_null() {
                None
            } else {
                Some(Upload {
                    file: text(&u["file"])?,
                    box_size: num(&u["box_size"])?,
                    total: num(&u["total"])?,
                    write_cap: secret(&u["write_cap"])?,
                    sent: num(&u["sent"])?,
                    next: bytes(&u["next"])?,
                })
            },
        });
    }
    let jn = &j["joining"];
    if !jn.is_null() {
        c.joining = Some(joining_of(jn)?);
    }
    let i = &j["inducting"];
    if !i.is_null() {
        let s = &i["sealed"];
        c.inducting = Some(Inducting {
            voucher: secret(&i["voucher"])?,
            payload: opt_secret(&i["payload"])?,
            voucher_write_cap: secret(&i["voucher_write_cap"])?,
            box1: bytes(&i["box1"])?,
            sealing: i["sealing"].as_bool().unwrap_or(false),
            sealed: if s.is_null() {
                None
            } else {
                Some(Sealed {
                    name: text(&s["name"])?,
                    mutated_read_cap: secret(&s["mutated_read_cap"])?,
                    reply: bytes(&s["reply"])?,
                    version: s["version"].as_u64().unwrap_or(1) as u8,
                })
            },
        });
    }
    for d in list(&j["downloads"])? {
        c.downloads.push(Download {
            stream: bytes(&d["stream"])?,
            index: bytes(&d["index"])?,
            next: bytes(&d["next"])?,
            read_cap: secret(&d["read_cap"])?,
            total: opt_num(&d["total"])?,
        });
    }
    Ok(c)
}

fn line_of(j: &Value) -> Result<Line> {
    let n = &j["notice"];
    let a = &j["attachment"];
    let t = &j["tally"];
    Ok(Line {
        id: num(&j["id"])?,
        sender: bytes(&j["sender"])?,
        index: bytes(&j["index"])?,
        text: text(&j["text"])?,
        notice: if n.is_null() {
            None
        } else {
            let kind = NoticeKind::from_code(num(&n["kind"])? as u32)
                .ok_or_else(|| e("unknown notice"))?;
            Some(Notice {
                kind,
                args: list(&n["args"])?.iter().map(text).collect::<Result<_>>()?,
            })
        },
        status: if j["status"].as_bool() == Some(true) {
            Status::Pending
        } else {
            Status::Sent
        },
        idx64: j["idx64"].as_u64(),
        time: j["time"].as_i64().unwrap_or(0),
        attachment: if a.is_null() {
            None
        } else {
            Some(Attachment {
                name: text(&a["name"])?,
                filetype: text(&a["filetype"])?,
                size: num(&a["size"])?,
                file: text(&a["file"])?,
            })
        },
        tally: if t.is_null() {
            None
        } else {
            Some(Tally::from_body(num(&t["kind"])? as u64, &bytes(&t["body"])?).ok_or_else(|| e("not a tally"))?)
        },
    })
}

fn encode(v: &Value) -> Vec<u8> {
    serde_json::to_vec(v).expect("JSON is written")
}

/// A database file never synced, for [`Options::no_sync`]: redb syncs on creating, opening and
/// closing a database too, not only on a durable commit.
#[derive(Debug)]
struct NoSync(redb::backends::FileBackend);

impl redb::StorageBackend for NoSync {
    fn len(&self) -> std::io::Result<u64> {
        self.0.len()
    }

    fn read(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
        self.0.read(offset, len)
    }

    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }

    fn sync_data(&self, _: bool) -> std::io::Result<()> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.0.write(offset, data)
    }
}

/// The unsealed database under `dir`, made if it is not there; synced unless `no_sync`.
fn plain_db(dir: &StateDir, no_sync: bool) -> Result<Database> {
    let backend = redb::backends::FileBackend::new(dir.read_write(PLAIN).map_err(e)?).map_err(e)?;
    if no_sync {
        Database::builder().create_with_backend(NoSync(backend)).map_err(e)
    } else {
        Database::builder().create_with_backend(backend).map_err(e)
    }
}

/// Write over a file and remove it. Flash storage may keep its old blocks anyway.
fn wipe(dir: &StateDir, name: &str) -> std::io::Result<()> {
    let len = dir.len(name)?;
    let mut f = dir.write_over(name)?;
    let zeros = vec![0u8; 64 * 1024];
    let mut left = len;
    while left > 0 {
        let n = left.min(zeros.len() as u64) as usize;
        f.write_all(&zeros[..n])?;
        left -= n as u64;
    }
    f.sync_all()?;
    dir.remove(name)
}

impl Store {
    /// Open the state in the directory at `dir`, making it if need be: [`Store::open_dir`] on the
    /// directory, opened.
    pub fn open(dir: impl AsRef<Path>, opts: Options) -> Result<Store> {
        Store::open_dir(StateDir::create(dir).map_err(e)?, opts)
    }

    /// Open the state in `dir`, a directory already open. Nothing after names a path: every file
    /// of the state is reached through `dir`, so a caller may open it and then give up its other
    /// access to the file system. The directory and all under it are made their owner's alone,
    /// as [`StateDir::owner_only`] makes them.
    pub fn open_dir(dir: StateDir, opts: Options) -> Result<Store> {
        dir.owner_only().map_err(e)?;
        let has = |name| dir.exists(name).map_err(e);
        let (db, sealed) = match &opts.key {
            None if has(SEALED)? || has(SEALING)? => {
                return Err(StoreError::Locked);
            }
            None => (plain_db(&dir, opts.no_sync)?, None),
            Some(_) if has(PLAIN)? || has(SEALING)? => {
                return Err(StoreError::Unsealed);
            }
            Some(k) => {
                let lock = dir.lock().map_err(|_| e("the state is open elsewhere"))?;
                let f = SealedFile::open(dir.clone(), SEALED, k.clone(), opts.no_sync).map_err(|x| match x {
                    Unopened::Locked => StoreError::Locked,
                    Unopened::Io(x) => e(x),
                })?;
                let f = Arc::new(f);
                let db = Database::builder()
                    .create_with_backend(Backend(f.clone()))
                    .map_err(e)?;
                (db, Some((f, lock)))
            }
        };
        let (sealed, lock) = sealed.unzip();
        let tx = db.begin_write().map_err(e)?;
        {
            let mut m = tx.open_table(META).map_err(e)?;
            let v = m.get("version").map_err(e)?.map(|v| v.value().to_vec());
            match v {
                None => {
                    m.insert("version", VERSION).map_err(e)?;
                }
                Some(v) if v == VERSION => {}
                Some(v) => return Err(e(format!("state of version {v:?}"))),
            }
            tx.open_table(RECORDS).map_err(e)?;
            tx.open_table(LINES).map_err(e)?;
        }
        tx.commit().map_err(e)?;
        let st = Store {
            dir,
            db,
            opts,
            saved: HashMap::new(),
            sealed,
            _lock: lock,
        };
        st.save()?;
        Ok(st)
    }

    /// The whole state; `me` is our name when none is saved.
    pub fn load(&mut self, me: &str) -> Result<State> {
        let tx = self.db.begin_read().map_err(e)?;
        let meta = tx.open_table(META).map_err(e)?;
        let records = tx.open_table(RECORDS).map_err(e)?;
        let lines = tx.open_table(LINES).map_err(e)?;
        let mut st = State {
            me: me.into(),
            chats: Vec::new(),
        };
        if let Some(n) = meta.get("me").map_err(e)? {
            st.me = String::from_utf8_lossy(n.value()).into();
        }
        let order: Vec<String> = match meta.get("order").map_err(e)? {
            Some(o) => serde_json::from_slice(o.value()).map_err(e)?,
            None => Vec::new(),
        };
        for id in order {
            let rec = records
                .get(id.as_str())
                .map_err(e)?
                .ok_or_else(|| e(format!("no conversation {id}")))?
                .value()
                .to_vec();
            let mut c = chat_of(&serde_json::from_slice(&rec).map_err(e)?)?;
            for l in lines
                .range((id.as_str(), 0)..=(id.as_str(), u64::MAX))
                .map_err(e)?
            {
                let (_, v) = l.map_err(e)?;
                c.log
                    .push(line_of(&serde_json::from_slice(v.value()).map_err(e)?)?);
            }
            self.saved.insert(id, rec);
            st.chats.push(c);
        }
        Ok(st)
    }

    /// Seal the database and write it out whole, if the state is sealed.
    fn save(&self) -> Result<()> {
        match &self.sealed {
            Some(f) => f.save().map_err(e),
            None => Ok(()),
        }
    }

    /// Write a file and sync it and its directory, so that it is on disk before any state that
    /// names it.
    fn keep(&self, f: &FileWrite) -> Result<()> {
        let name = within(&f.file)
            .map_err(|_| e(format!("{:?} is outside the state directory", f.file)))?;
        let parent = name.parent().unwrap_or(Path::new(""));
        self.dir.create_dirs(parent).map_err(e)?;
        let tmp = parent.join(format!(".tmp-{}", rand::random::<u64>()));
        let written = self
            .dir
            .create_new(&tmp)
            .and_then(|mut file| {
                match &self.opts.key {
                    Some(k) => file.write_all(&seal_file(k, &f.bytes))?,
                    None => file.write_all(&f.bytes)?,
                }
                if !self.opts.no_sync {
                    file.sync_all()?;
                }
                Ok(())
            })
            .and_then(|()| self.dir.rename(&tmp, name));
        if let Err(x) = written {
            let _ = self.dir.remove(&tmp);
            return Err(e(x));
        }
        if !self.opts.no_sync {
            self.dir.sync(parent).map_err(e)?;
        }
        Ok(())
    }

    /// Save what a step changed: first the files it keeps, then its changes to the state, in one
    /// transaction. Nothing the step asks for may be done before this returns without error.
    pub fn commit(&mut self, st: &State, r: &StepResult) -> Result<()> {
        for f in &r.files {
            self.keep(f)?;
        }
        let ch = &r.changes;
        let mut records: Vec<(ChatId, Vec<u8>)> = Vec::new();
        for id in &ch.chats {
            let Some(c) = st.chat(id) else { continue };
            let rec = encode(&chat_json(c));
            if self.saved.get(id) != Some(&rec) {
                records.push((id.clone(), rec));
            }
        }
        if records.is_empty()
            && ch.lines.is_empty()
            && ch.dropped.is_empty()
            && ch.removed.is_empty()
        {
            return Ok(());
        }
        let mut tx = self.db.begin_write().map_err(e)?;
        // A sealed database is in memory, where a durable commit costs nothing; only a durable
        // one is written through to the bytes that are sealed and saved.
        if self.opts.no_sync && self.sealed.is_none() {
            tx.set_durability(Durability::None);
        }
        {
            let mut rt = tx.open_table(RECORDS).map_err(e)?;
            let mut lt = tx.open_table(LINES).map_err(e)?;
            for id in &ch.removed {
                rt.remove(id.as_str()).map_err(e)?;
                let gone: Vec<u64> = lt
                    .range((id.as_str(), 0)..=(id.as_str(), u64::MAX))
                    .map_err(e)?
                    .map(|r| r.map(|(k, _)| k.value().1))
                    .collect::<std::result::Result<_, _>>()
                    .map_err(e)?;
                for n in gone {
                    lt.remove((id.as_str(), n)).map_err(e)?;
                }
            }
            for (id, rec) in &records {
                rt.insert(id.as_str(), rec.as_slice()).map_err(e)?;
            }
            for (id, ls) in &ch.lines {
                let Some(c) = st.chat(id) else { continue };
                for l in c.log.iter().filter(|l| ls.contains(&l.id)) {
                    lt.insert((id.as_str(), l.id as u64), encode(&line_json(l)).as_slice())
                        .map_err(e)?;
                }
            }
            for (id, ls) in &ch.dropped {
                for &n in ls {
                    lt.remove((id.as_str(), n as u64)).map_err(e)?;
                }
            }
            let mut m = tx.open_table(META).map_err(e)?;
            let order: Vec<&str> = st.chats.iter().map(|c| c.id.as_str()).collect();
            m.insert("order", serde_json::to_vec(&order).unwrap().as_slice())
                .map_err(e)?;
            m.insert("me", st.me.as_bytes()).map_err(e)?;
        }
        tx.commit().map_err(e)?;
        self.save()?;
        for (id, rec) in records {
            self.saved.insert(id, rec);
        }
        for id in &ch.removed {
            self.saved.remove(id);
        }
        Ok(())
    }

    /// The conversations whose record or lines differ from what was last saved: a step that
    /// changed them without saying so. For tests.
    pub fn unsaved(&self, st: &State) -> Result<Vec<ChatId>> {
        let tx = self.db.begin_read().map_err(e)?;
        let rt = tx.open_table(RECORDS).map_err(e)?;
        let lt = tx.open_table(LINES).map_err(e)?;
        let mut out = Vec::new();
        for c in &st.chats {
            let rec = encode(&chat_json(c));
            let saved = rt
                .get(c.id.as_str())
                .map_err(e)?
                .map(|v| v.value().to_vec());
            let lines: Vec<Vec<u8>> = lt
                .range((c.id.as_str(), 0)..=(c.id.as_str(), u64::MAX))
                .map_err(e)?
                .map(|r| r.map(|(_, v)| v.value().to_vec()))
                .collect::<std::result::Result<_, _>>()
                .map_err(e)?;
            let want: Vec<Vec<u8>> = c.log.iter().map(|l| encode(&line_json(l))).collect();
            if saved.as_ref() != Some(&rec) || lines != want {
                out.push(c.id.clone());
            }
        }
        Ok(out)
    }
}

/// Where the files are: a directory held open, or one opened by its path at each use.
enum Root {
    Path(PathBuf),
    Dir(StateDir),
}

/// The files under the state directory, for an [`crate::protocols::katzenqt1::client::Executor`].
pub struct StoreFiles {
    root: Root,
    key: Option<Secret>,
}

impl StoreFiles {
    /// The files under the state directory at the path `dir`, sealed with `key` if the state is;
    /// the directory is opened by its path each time a file is read or removed. See
    /// [`StoreFiles::in_dir`] for one held open.
    pub fn new(dir: PathBuf, key: Option<Secret>) -> StoreFiles {
        StoreFiles { root: Root::Path(dir), key }
    }

    /// The files under the state directory `dir`, held open, sealed with `key` if the state is.
    pub fn in_dir(dir: StateDir, key: Option<Secret>) -> StoreFiles {
        StoreFiles { root: Root::Dir(dir), key }
    }

    fn dir(&self) -> std::io::Result<StateDir> {
        match &self.root {
            Root::Path(p) => StateDir::open(p),
            Root::Dir(d) => Ok(d.clone()),
        }
    }
}

/// `name` as a name under the state directory, which it may not leave.
fn within(name: &str) -> std::io::Result<&Path> {
    let rel = Path::new(name);
    if rel.components().any(|c| !matches!(c, std::path::Component::Normal(_))) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "outside the state directory",
        ));
    }
    Ok(rel)
}

impl Files for StoreFiles {
    fn read(&self, name: &str) -> std::io::Result<Vec<u8>> {
        let kept = self.dir()?.read(within(name)?)?;
        let Some(k) = &self.key else { return Ok(kept) };
        let mut plain = open_file(k, &kept).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "sealed with another key, or changed")
        })?;
        Ok(std::mem::take(&mut *plain))
    }

    fn remove(&self, name: &str) -> std::io::Result<()> {
        match self.dir()?.remove(within(name)?) {
            Err(x) if x.kind() == std::io::ErrorKind::NotFound => Ok(()),
            r => r,
        }
    }
}

impl Store {
    pub fn files(&self) -> StoreFiles {
        StoreFiles::in_dir(self.dir.clone(), self.opts.key.clone())
    }

    /// Seal the unsealed state in the directory at `dir` with `key`: [`Store::reseal_dir`] on the
    /// directory, opened. Nothing to do if there is no directory.
    pub fn reseal(dir: &Path, key: Secret) -> Result<()> {
        match StateDir::open(dir) {
            Ok(d) => Store::reseal_dir(&d, key),
            Err(x) if x.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(x) => Err(e(x)),
        }
    }

    /// Seal the unsealed state in `dir`, a directory already open, with `key`, in place: the
    /// database becomes `state.sealed`, each file beside it is sealed whole, and the unsealed
    /// database is written over and removed. One cut short is finished by calling this again.
    pub fn reseal_dir(dir: &StateDir, key: Secret) -> Result<()> {
        dir.owner_only().map_err(e)?;
        if dir.exists(PLAIN).map_err(e)? {
            write_in_place_at(dir, Path::new(SEALING), b"", false).map_err(e)?;
            // Opened and closed, so that what is sealed is a database closed cleanly.
            drop(plain_db(dir, false)?);
            let bytes = zeroize::Zeroizing::new(dir.read(PLAIN).map_err(e)?);
            SealedFile::new(dir.clone(), SEALED, key.clone(), false, bytes)
                .save()
                .map_err(e)?;
        }
        if !dir.exists(SEALING).map_err(e)? {
            return Ok(());
        }
        for name in dir.files().map_err(e)? {
            if [PLAIN, SEALED, SEALING].contains(&name.as_str()) || name.ends_with(".tmp") {
                continue;
            }
            let kept = zeroize::Zeroizing::new(dir.read(&name).map_err(e)?);
            if !is_sealed(&kept) {
                write_in_place_at(dir, Path::new(&name), &seal_file(&key, &kept), false)
                    .map_err(e)?;
            }
        }
        if dir.exists(PLAIN).map_err(e)? {
            wipe(dir, PLAIN).map_err(e)?;
        }
        dir.remove(SEALING).map_err(e)?;
        dir.sync("").map_err(e)?;
        Ok(())
    }
}
