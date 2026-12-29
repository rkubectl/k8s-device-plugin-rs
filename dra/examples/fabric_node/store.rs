//! Each transaction models one conditional command on the simulated device.
//! The root is a private, trusted directory on a local filesystem.
use std::fs;
use std::io;
use std::io::Write as _;
use std::os::unix::fs::DirBuilderExt as _;
#[cfg(test)]
use std::sync::OnceLock;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
#[cfg(test)]
use std::sync::atomic::Ordering;

use camino::Utf8Path;
use camino::Utf8PathBuf;
use camino_tempfile::NamedUtf8TempFile;
#[cfg(test)]
use parking_lot::Mutex;
use serde_json as json;
use sha2::Digest as _;
use sha2::Sha256;

use super::device::State;

const SNAPSHOT: &str = "device";
const FORMAT: &[u8] = b"fabric-node-v1\n";
const MAX_PAYLOAD: usize = 4 * 1024 * 1024;

// Armed only in a dedicated child test process. Exit before dropping the
// file lock or returning the result to the worker.
#[cfg(test)]
pub(super) static EXIT_AFTER_WRITES: OnceLock<AtomicUsize> = OnceLock::new();

#[derive(Debug)]
pub(super) enum Store {
    #[cfg(test)]
    Memory(Mutex<State>),
    Disk(Utf8PathBuf),
}

impl Store {
    pub(super) fn create(root: &Utf8Path, state: &State) -> io::Result<Self> {
        // Provision once. A missing snapshot in an existing directory is loss.
        fs::DirBuilder::new().mode(0o700).create(root)?;
        Self::save(root, state)?;
        Ok(Self::Disk(root.to_owned()))
    }

    pub(super) fn open(root: &Utf8Path) -> io::Result<Self> {
        Self::load(root)?;
        Ok(Self::Disk(root.to_owned()))
    }

    pub(super) fn read<T>(&self, read: impl FnOnce(&State) -> io::Result<T>) -> io::Result<T> {
        match self {
            #[cfg(test)]
            Self::Memory(state) => read(&state.lock()),
            // Atomic replacement gives readers a complete old or new snapshot.
            Self::Disk(root) => read(&Self::load(root)?),
        }
    }

    pub(super) fn update<T>(
        &self,
        apply: impl FnOnce(&mut State) -> io::Result<T>,
    ) -> io::Result<T> {
        match self {
            #[cfg(test)]
            Self::Memory(state) => apply(&mut state.lock()),
            Self::Disk(root) => {
                // Lock the stable directory inode, never the replaced snapshot.
                let directory = fs::File::open(root)?;
                directory.lock()?;
                let mut state = Self::load(root)?;
                let result = apply(&mut state)?;
                Self::save(root, &state)?;
                #[cfg(test)]
                if EXIT_AFTER_WRITES
                    .get()
                    .is_some_and(|count| count.fetch_sub(1, Ordering::Relaxed) == 1)
                {
                    std::process::exit(86);
                }
                Ok(result)
            }
        }
    }

    fn save(root: &Utf8Path, state: &State) -> io::Result<()> {
        state.validate()?;
        let bytes = json::to_vec(state)?;
        if bytes.len() > MAX_PAYLOAD {
            return Err(io::Error::other("simulator history exceeds snapshot limit"));
        }
        let mut stage = NamedUtf8TempFile::new_in(root)?;
        stage.write_all(FORMAT)?;
        stage.write_all(&Sha256::digest(&bytes))?;
        stage.write_all(&bytes)?;
        stage.as_file().sync_all()?;
        stage
            .persist(root.join(SNAPSHOT))
            .map_err(io::Error::other)?;
        fs::File::open(root)?.sync_all()
    }

    fn load(root: &Utf8Path) -> io::Result<State> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid device snapshot");
        let path = root.join(SNAPSHOT);
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.is_file() || metadata.len() > (FORMAT.len() + 32 + MAX_PAYLOAD) as u64 {
            return Err(invalid());
        }
        let bytes = fs::read(path)?;
        let (digest, payload) = bytes
            .strip_prefix(FORMAT)
            .and_then(|data| data.split_at_checked(32))
            .ok_or_else(invalid)?;
        if digest != &Sha256::digest(payload)[..] {
            return Err(invalid());
        }
        let state = json::from_slice::<State>(payload)?;
        state.validate()?;
        Ok(state)
    }
}
