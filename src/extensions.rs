use crate::{error::Error, protocol::SftpString, ser};

pub const LIMITS: &str = "limits@openssh.com";
pub const HARDLINK: &str = "hardlink@openssh.com";
pub const FSYNC: &str = "fsync@openssh.com";
pub const STATVFS: &str = "statvfs@openssh.com";
pub const EXPAND_PATH: &str = "expand-path@openssh.com";

macro_rules! impl_try_into_bytes {
    ($struct:ty) => {
        impl TryInto<Vec<u8>> for $struct {
            type Error = Error;

            fn try_into(self) -> Result<Vec<u8>, Self::Error> {
                ser::to_bytes(&self).map(|b| b.to_vec())
            }
        }
    };
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LimitsExtension {
    pub max_packet_len: u64,
    pub max_read_len: u64,
    pub max_write_len: u64,
    pub max_open_handles: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HardlinkExtension {
    pub oldpath: SftpString,
    pub newpath: SftpString,
}

impl_try_into_bytes!(HardlinkExtension);

#[derive(Debug, Serialize, Deserialize)]
pub struct FsyncExtension {
    #[serde(with = "serde_bytes")]
    pub handle: Vec<u8>,
}

impl_try_into_bytes!(FsyncExtension);

#[derive(Debug, Serialize, Deserialize)]
pub struct StatvfsExtension {
    pub path: SftpString,
}

impl_try_into_bytes!(StatvfsExtension);

#[derive(Debug, Serialize, Deserialize)]
pub struct ExpandPathExtension {
    pub path: SftpString,
}

impl_try_into_bytes!(ExpandPathExtension);

#[derive(Debug, Serialize, Deserialize)]
pub struct Statvfs {
    /// The file system block size
    pub block_size: u64,
    /// The fundamental file system block size
    pub fragment_size: u64,
    /// The number of blocks.
    ///
    /// Units are in units of `fragment_size`
    pub blocks: u64,
    /// The number of free blocks in the file system
    pub blocks_free: u64,
    /// The number of free blocks for unprivileged users
    pub blocks_avail: u64,
    /// The total number of file inodes
    pub inodes: u64,
    /// The number of free file inodes
    pub inodes_free: u64,
    /// The number of free file inodes for unprivileged users
    pub inodes_avail: u64,
    /// The file system id
    pub fs_id: u64,
    /// The mount flags
    pub flags: u64,
    /// The maximum filename length
    pub name_max: u64,
}

pub const POSIX_RENAME: &str = "posix-rename@openssh.com";
pub const FSTATVFS: &str = "fstatvfs@openssh.com";
pub const COPY_DATA: &str = "copy-data";

#[derive(Debug, Serialize, Deserialize)]
pub struct PosixRenameExtension {
    pub oldpath: SftpString,
    pub newpath: SftpString,
}
impl_try_into_bytes!(PosixRenameExtension);
#[derive(Debug, Serialize, Deserialize)]
pub struct FstatvfsExtension {
    #[serde(with = "serde_bytes")]
    pub handle: Vec<u8>,
}
impl_try_into_bytes!(FstatvfsExtension);
#[derive(Debug, Serialize, Deserialize)]
pub struct CopyDataExtension {
    #[serde(with = "serde_bytes")]
    pub read_handle: Vec<u8>,
    pub read_offset: u64,
    pub read_length: u64,
    #[serde(with = "serde_bytes")]
    pub write_handle: Vec<u8>,
    pub write_offset: u64,
}
impl_try_into_bytes!(CopyDataExtension);
