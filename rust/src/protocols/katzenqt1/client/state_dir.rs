//! The state directory, held open by a descriptor: each file of the state is read, written,
//! renamed, removed, listed and synced relative to it (`openat`, `renameat`, `unlinkat`,
//! `fstatat`, `mkdirat`, `fdopendir`, `fsync`, `flock`), never by a path from the process's
//! working directory or root. So the directory can be opened first and every other access to the
//! file system given up, as under Capsicum's capability mode, and the state still works.
//!
//! Every name is relative to the directory and may not leave it: a name with a root, a `..` or a
//! `.` in it is refused.

use std::ffi::OsStr;
use std::io::Read;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::path::{Component, Path};
use std::sync::Arc;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

/// A directory held open, that the state's files are kept in.
#[derive(Clone, Debug)]
pub struct StateDir(Arc<OwnedFd>);

fn outside() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, "outside the state directory")
}

/// `name`, if it names something under the directory without leaving it.
fn checked(name: &Path) -> std::io::Result<&Path> {
    if name.as_os_str().is_empty() || name.components().any(|c| !matches!(c, Component::Normal(_))) {
        return Err(outside());
    }
    Ok(name)
}

fn is_dir(fd: BorrowedFd<'_>) -> std::io::Result<()> {
    if FileType::from_raw_mode(rustix::fs::fstat(fd)?.st_mode) != FileType::Directory {
        return Err(std::io::Error::new(std::io::ErrorKind::NotADirectory, "not a directory"));
    }
    Ok(())
}

const DIR: OFlags = OFlags::RDONLY.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);

impl StateDir {
    /// The directory at `path`, made first if it is not there. This is the one step that names a
    /// path; see [`StateDir::from_fd`] for a directory opened by the caller.
    pub fn create(path: impl AsRef<Path>) -> std::io::Result<StateDir> {
        std::fs::create_dir_all(path.as_ref())?;
        StateDir::open(path)
    }

    /// The directory at `path`, which must be there.
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<StateDir> {
        let fd = rustix::fs::openat(rustix::fs::CWD, path.as_ref(), DIR, Mode::empty())?;
        Ok(StateDir(Arc::new(fd)))
    }

    /// A directory the caller has opened already, as a sandboxed process does before it gives up
    /// its other access to the file system.
    pub fn from_fd(fd: impl Into<OwnedFd>) -> std::io::Result<StateDir> {
        let fd = fd.into();
        is_dir(fd.as_fd())?;
        Ok(StateDir(Arc::new(fd)))
    }

    /// The file `name` opened with `flags`, made with `mode` if `flags` say so.
    fn file(&self, name: &Path, flags: OFlags, mode: Mode) -> std::io::Result<std::fs::File> {
        let fd = rustix::fs::openat(&*self.0, checked(name)?, flags | OFlags::CLOEXEC, mode)?;
        Ok(std::fs::File::from(fd))
    }

    /// The directory `name` under this one, or this one if `name` is empty.
    fn sub(&self, name: &Path) -> std::io::Result<OwnedFd> {
        let name = if name.as_os_str().is_empty() { Path::new(".") } else { checked(name)? };
        Ok(rustix::fs::openat(&*self.0, name, DIR, Mode::empty())?)
    }

    /// All of the file `name`.
    pub fn read(&self, name: impl AsRef<Path>) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        self.file(name.as_ref(), OFlags::RDONLY, Mode::empty())?.read_to_end(&mut out)?;
        Ok(out)
    }

    /// Whether there is anything named `name`.
    pub fn exists(&self, name: impl AsRef<Path>) -> std::io::Result<bool> {
        match rustix::fs::statat(&*self.0, checked(name.as_ref())?, AtFlags::empty()) {
            Ok(_) => Ok(true),
            Err(Errno::NOENT) => Ok(false),
            Err(x) => Err(x.into()),
        }
    }

    /// The length of the file `name`.
    pub fn len(&self, name: impl AsRef<Path>) -> std::io::Result<u64> {
        let st = rustix::fs::statat(&*self.0, checked(name.as_ref())?, AtFlags::empty())?;
        Ok(st.st_size as u64)
    }

    /// A new file `name`, for writing, readable and writable by its owner only; it may not be
    /// there already.
    pub fn create_new(&self, name: impl AsRef<Path>) -> std::io::Result<std::fs::File> {
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL;
        self.file(name.as_ref(), flags, Mode::from_bits_truncate(0o600))
    }

    /// The file `name` for reading and writing, made if it is not there, as
    /// [`std::fs::OpenOptions`] makes one.
    pub fn read_write(&self, name: impl AsRef<Path>) -> std::io::Result<std::fs::File> {
        let flags = OFlags::RDWR | OFlags::CREATE;
        self.file(name.as_ref(), flags, Mode::from_bits_truncate(0o666))
    }

    /// The file `name`, which must be there, for writing over.
    pub fn write_over(&self, name: impl AsRef<Path>) -> std::io::Result<std::fs::File> {
        self.file(name.as_ref(), OFlags::WRONLY, Mode::empty())
    }

    /// Rename `from` to `to`, in place of any file `to` there was.
    pub fn rename(&self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> std::io::Result<()> {
        let (from, to) = (checked(from.as_ref())?, checked(to.as_ref())?);
        Ok(rustix::fs::renameat(&*self.0, from, &*self.0, to)?)
    }

    /// Remove the file `name`.
    pub fn remove(&self, name: impl AsRef<Path>) -> std::io::Result<()> {
        Ok(rustix::fs::unlinkat(&*self.0, checked(name.as_ref())?, AtFlags::empty())?)
    }

    /// Make the directory `name` and those it is under, as need be; nothing if `name` is empty.
    pub fn create_dirs(&self, name: impl AsRef<Path>) -> std::io::Result<()> {
        let name = name.as_ref();
        if name.as_os_str().is_empty() {
            return Ok(());
        }
        let mut at = std::path::PathBuf::new();
        for c in checked(name)?.components() {
            at.push(c);
            match rustix::fs::mkdirat(&*self.0, &at, Mode::from_bits_truncate(0o777)) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(x) => return Err(x.into()),
            }
        }
        Ok(())
    }

    /// Sync the directory `name` under this one, or this one if `name` is empty, so that what
    /// was renamed or removed in it is on disk.
    pub fn sync(&self, name: impl AsRef<Path>) -> std::io::Result<()> {
        Ok(rustix::fs::fsync(self.sub(name.as_ref())?)?)
    }

    /// The directory opened anew and locked for as long as what is returned is held, so that one
    /// holder at a time has it. Another open of the directory, not this descriptor, so that the
    /// lock goes when it is dropped, whoever else holds this one.
    pub fn lock(&self) -> std::io::Result<std::fs::File> {
        let f = std::fs::File::from(self.sub(Path::new(""))?);
        f.try_lock().map_err(|x| match x {
            std::fs::TryLockError::Error(x) => x,
            std::fs::TryLockError::WouldBlock => std::io::ErrorKind::WouldBlock.into(),
        })?;
        Ok(f)
    }

    /// The files under the directory, at any depth, by their names relative to it.
    pub fn files(&self) -> std::io::Result<Vec<String>> {
        let mut out = Vec::new();
        self.walk(self.sub(Path::new(""))?, "", &mut out)?;
        Ok(out)
    }

    fn walk(&self, dir: OwnedFd, rel: &str, out: &mut Vec<String>) -> std::io::Result<()> {
        let mut subs = Vec::new();
        for x in rustix::fs::Dir::new(dir)? {
            let x = x?;
            let name = x.file_name().to_bytes();
            if name == b"." || name == b".." {
                continue;
            }
            let name = String::from_utf8_lossy(name);
            let name = if rel.is_empty() { name.into_owned() } else { format!("{rel}/{name}") };
            let kind = match x.file_type() {
                FileType::Unknown => {
                    let st = rustix::fs::statat(&*self.0, Path::new(&name), AtFlags::SYMLINK_NOFOLLOW)?;
                    FileType::from_raw_mode(st.st_mode)
                }
                k => k,
            };
            if kind == FileType::Directory {
                subs.push(name);
            } else {
                out.push(name);
            }
        }
        for name in subs {
            let fd = self.sub(Path::new(&name))?;
            self.walk(fd, &name, out)?;
        }
        Ok(())
    }
}

impl AsFd for StateDir {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

/// `name` with `.tmp` after it.
pub(crate) fn tmp_name(name: &Path) -> std::path::PathBuf {
    let mut tmp = name.as_os_str().to_owned();
    tmp.push(OsStr::new(".tmp"));
    tmp.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_may_not_leave_the_directory() {
        for bad in ["", "/etc/passwd", "../x", "a/../../x", "./x"] {
            assert!(checked(Path::new(bad)).is_err(), "{bad:?}");
        }
        for good in ["x", "a/b/c.bin", ".sealing", "state.sealed.tmp"] {
            assert!(checked(Path::new(good)).is_ok(), "{good:?}");
        }
    }
}
