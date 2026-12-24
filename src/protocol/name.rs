use serde::{Deserialize, Serialize};

use super::{impl_packet_for, impl_request_id, File, Packet, RequestId};

/// Implementation for `SSH_FXP_NAME`
#[derive(Debug, Serialize, Deserialize)]
pub struct Name {
    pub id: u32,
    #[serde(deserialize_with = "files")]
    pub files: Vec<File>,
}

fn files<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<File>, D::Error> {
    use super::{FileAttributes, SftpString};
    use serde::de::{SeqAccess, Visitor};

    #[derive(Deserialize)]
    struct LastFile(
        SftpString,
        String,
        #[serde(deserialize_with = "FileAttributes::reply_tail")] FileAttributes,
    );

    struct Files;
    impl<'de> Visitor<'de> for Files {
        type Value = Vec<File>;

        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("SFTP NAME entries")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            // deserialize_any starts with the remaining wire bytes, including
            // the count. Each entry needs two string lengths and the flags.
            let bytes = seq.size_hint().unwrap_or(0);
            let count = seq
                .next_element::<u32>()?
                .ok_or_else(|| serde::de::Error::custom("missing SFTP NAME count"))?
                as usize;
            if count > bytes.saturating_sub(4) / 12 {
                return Err(serde::de::Error::custom(
                    "SFTP NAME count exceeds remaining payload",
                ));
            }

            // Match Serde's Vec<File> allocation, including its 1 MiB cap.
            // Boundless charges the retained listing by capacity.
            let mut files =
                Vec::with_capacity(count.min((1024 * 1024) / std::mem::size_of::<File>()));
            if count == 0 {
                return Ok(files);
            }
            for _ in 1..count {
                files.push(
                    seq.next_element()?
                        .ok_or_else(|| serde::de::Error::custom("missing SFTP NAME entry"))?,
                );
            }
            let LastFile(filename, longname, attrs) = seq
                .next_element()?
                .ok_or_else(|| serde::de::Error::custom("missing final SFTP NAME entry"))?;
            files.push(File {
                filename,
                longname,
                attrs,
            });
            Ok(files)
        }
    }
    d.deserialize_any(Files)
}

impl_request_id!(Name);
impl_packet_for!(Name);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{de, ser};

    #[test]
    fn one_name_retains_one_file_slot() {
        let mut bytes = ser::to_bytes(&(1_u32, 1_u32, "", "", 0_u32)).unwrap();
        let name: Name = de::from_bytes(&mut bytes).unwrap();
        assert_eq!(name.files.len(), 1);
        assert_eq!(name.files.capacity(), 1);
    }

    #[test]
    fn impossible_name_count_fails_before_decoding_entries() {
        // Twelve bytes pass the generic one-byte-per-item check for a
        // count of twelve, but can hold only one minimal NAME entry.
        let mut bytes = ser::to_bytes(&(1_u32, 12_u32, "", "", 0_u32)).unwrap();
        assert!(matches!(
            de::from_bytes::<Name>(&mut bytes),
            Err(crate::error::Error::BadMessage(_))
        ));
        assert_eq!(bytes.len(), 12);
    }

    #[test]
    fn extended_attrs_are_preserved() {
        // SIZE | EXTENDED with one pair, then SIZE
        let mut bytes = ser::to_bytes(&(
            (1_u32, 2_u32),
            ("a", "", 0x8000_0001_u32, 10_u64, 1_u32, "k", "v"),
            ("b", "", 1_u32, 20_u64),
        ))
        .unwrap();
        let name: Name = de::from_bytes(&mut bytes).unwrap();

        let sizes: Vec<_> = name.files.iter().map(|f| f.attrs.size).collect();
        assert_eq!(sizes, [Some(10), Some(20)]);
        assert_eq!(name.files[0].attrs.extended[0].kind, b"k");
        assert_eq!(name.files[0].attrs.extended[0].data, b"v");
        assert!(name.files[1].attrs.extended.is_empty());
    }
}
