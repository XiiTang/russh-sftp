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
            let mut files = Vec::new();
            // The wire decoder gives the exact remaining NAME count. Unknown
            // attribute data before another entry could impersonate its filename.
            while seq.size_hint() != Some(1) {
                let Some(file) = seq.next_element()? else {
                    return Ok(files);
                };
                files.push(file);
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
    d.deserialize_seq(Files)
}

impl_request_id!(Name);
impl_packet_for!(Name);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{de, ser};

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
