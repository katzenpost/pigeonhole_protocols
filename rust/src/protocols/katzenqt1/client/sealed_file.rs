//! A file kept sealed whole: [`MAGIC`], then the file's bytes sealed by [`seal`] under a key of
//! 32 bytes, with the magic as associated data. The state's redb database lives in memory in a
//! [`SealedFile`], and the whole of it is sealed and written out after every commit.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use zeroize::{Zeroize, Zeroizing};

use crate::protocols::katzenqt1::client::seal;
use crate::protocols::katzenqt1::client::state_dir::{StateDir, tmp_name};
use crate::secret::Secret;

/// How every sealed file starts.
pub const MAGIC: &[u8; 8] = b"PHSTATE1";

/// `plain`, sealed whole as a file.
pub fn seal_file(key: &[u8], plain: &[u8]) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend(seal::seal(key, MAGIC, plain));
    out
}

/// What a sealed file holds; `None` if it is not one, was sealed with another key, or was changed.
pub fn open_file(key: &[u8], kept: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
    let sealed = kept.strip_prefix(MAGIC.as_slice())?;
    seal::open(key, MAGIC, sealed).ok()
}

pub fn is_sealed(kept: &[u8]) -> bool {
    kept.starts_with(MAGIC)
}

/// Write `bytes` to `path` in its place, as [`write_in_place_at`] does in the directory `path` is
/// in.
pub fn write_in_place(path: &Path, bytes: &[u8], no_sync: bool) -> std::io::Result<()> {
    let name = path.file_name().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "not a file's path")
    })?;
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    write_in_place_at(&StateDir::open(dir)?, Path::new(name), bytes, no_sync)
}

/// Write `bytes` to the file `name` under `dir` in its place: to a file beside it first, synced
/// unless `no_sync`, then renamed over it, and the directory it is in synced, so that a crash
/// leaves either the old file or the new one.
pub fn write_in_place_at(
    dir: &StateDir,
    name: &Path,
    bytes: &[u8],
    no_sync: bool,
) -> std::io::Result<()> {
    let tmp = tmp_name(name);
    let _ = dir.remove(&tmp);
    let written = dir
        .create_new(&tmp)
        .and_then(|mut f| {
            f.write_all(bytes)?;
            if !no_sync {
                f.sync_all()?;
            }
            Ok(())
        })
        .and_then(|()| dir.rename(&tmp, name));
    if let Err(e) = written {
        let _ = dir.remove(&tmp);
        return Err(e);
    }
    if !no_sync {
        dir.sync(name.parent().unwrap_or(Path::new("")))?;
    }
    Ok(())
}

/// A redb database's bytes, in memory, kept on disk sealed whole as a file under a directory.
pub struct SealedFile {
    dir: StateDir,
    name: PathBuf,
    key: Secret,
    no_sync: bool,
    bytes: RwLock<Zeroizing<Vec<u8>>>,
}

impl std::fmt::Debug for SealedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SealedFile({})", self.name.display())
    }
}

/// The file could not be opened with the key given.
#[derive(Debug)]
pub enum Unopened {
    Locked,
    Io(std::io::Error),
}

impl SealedFile {
    /// The database sealed as `name` under `dir`, or an empty one if there is no file there.
    pub fn open(
        dir: StateDir,
        name: impl Into<PathBuf>,
        key: Secret,
        no_sync: bool,
    ) -> Result<SealedFile, Unopened> {
        let name = name.into();
        let bytes = match dir.read(&name) {
            Ok(kept) => open_file(&key, &kept).ok_or(Unopened::Locked)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Zeroizing::new(Vec::new()),
            Err(e) => return Err(Unopened::Io(e)),
        };
        Ok(SealedFile::new(dir, name, key, no_sync, bytes))
    }

    /// A database of `bytes`, to be kept sealed as `name` under `dir`.
    pub fn new(
        dir: StateDir,
        name: impl Into<PathBuf>,
        key: Secret,
        no_sync: bool,
        bytes: Zeroizing<Vec<u8>>,
    ) -> SealedFile {
        SealedFile {
            dir,
            name: name.into(),
            key,
            no_sync,
            bytes: RwLock::new(bytes),
        }
    }

    /// Seal the whole database and write it in place of the last.
    pub fn save(&self) -> std::io::Result<()> {
        let sealed = seal_file(&self.key, &self.bytes.read().unwrap());
        write_in_place_at(&self.dir, &self.name, &sealed, self.no_sync)
    }
}

/// A [`SealedFile`] as redb's storage.
#[derive(Debug)]
pub struct Backend(pub Arc<SealedFile>);

fn out_of_range() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, "out of range")
}

impl redb::StorageBackend for Backend {
    fn len(&self) -> std::io::Result<u64> {
        Ok(self.0.bytes.read().unwrap().len() as u64)
    }

    fn read(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
        let b = self.0.bytes.read().unwrap();
        let start = usize::try_from(offset).map_err(|_| out_of_range())?;
        let end = start.checked_add(len).ok_or_else(out_of_range)?;
        b.get(start..end).map(<[u8]>::to_vec).ok_or_else(out_of_range)
    }

    fn set_len(&self, len: u64) -> std::io::Result<()> {
        let len = usize::try_from(len).map_err(|_| out_of_range())?;
        let mut b = self.0.bytes.write().unwrap();
        if len <= b.len() {
            b[len..].zeroize();
            b.truncate(len);
        } else if len <= b.capacity() {
            b.resize(len, 0);
        } else {
            // Grow into a new allocation and wipe the old one, rather than leave a copy behind.
            let mut grown = Zeroizing::new(Vec::with_capacity(len.max(b.capacity() * 2)));
            grown.extend_from_slice(&b);
            grown.resize(len, 0);
            *b = grown;
        }
        Ok(())
    }

    fn sync_data(&self, _: bool) -> std::io::Result<()> {
        // Written out whole by the store after each commit instead.
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        let mut b = self.0.bytes.write().unwrap();
        let start = usize::try_from(offset).map_err(|_| out_of_range())?;
        let end = start.checked_add(data.len()).ok_or_else(out_of_range)?;
        b.get_mut(start..end).ok_or_else(out_of_range)?.copy_from_slice(data);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sealed_file_opens_only_with_its_key() {
        let s = seal_file(&[1; 32], b"hello");
        assert!(is_sealed(&s));
        assert_eq!(&*open_file(&[1; 32], &s).unwrap(), b"hello");
        assert!(open_file(&[2; 32], &s).is_none());
        assert!(open_file(&[1; 32], b"hello").is_none());
        let mut t = s.clone();
        *t.last_mut().unwrap() ^= 1;
        assert!(open_file(&[1; 32], &t).is_none());
    }
}
