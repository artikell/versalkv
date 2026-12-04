use super::CodecLoad;
use crate::foundation::io::persistence::codec::decoder;
use crate::foundation::io::persistence::codec::decoder_compact;
use crate::foundation::io::persistence::codec::types::{
    load_len, QUICKLIST_NODE_CONTAINER_PACKED, QUICKLIST_NODE_CONTAINER_PLAIN, RDB_TYPE_LIST,
    RDB_TYPE_LIST_QUICKLIST, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_LIST_ZIPLIST,
};
use crate::foundation::io::persistence::codec::RdbWriter;
use crate::foundation::io::store::structure::list::{ListLp, ListValue};
use crate::foundation::io::store::Robj;
use crate::foundation::memory::value::ListOps;
use bytes::Bytes;
use std::collections::VecDeque;

pub struct ListCodec;

impl CodecLoad for ListCodec {
    fn load_dispatch(buf: &[u8], pos: &mut usize, type_byte: u8) -> Option<Robj> {
        if type_byte == RDB_TYPE_LIST_ZIPLIST {
            let data = decoder::load_string(buf, pos)?;
            let items = decoder_compact::ziplist_decode(&data)?;
            let mut list = ListLp::new();
            for item in items {
                list.push_back_with_threshold(&item, usize::MAX).ok()?;
            }
            return Some(Robj::ListListpack(list));
        }
        let list = ListCodec::load(buf, pos, type_byte)?;
        Some(Robj::ListQuicklist(ListValue::from_vecdeque(list)))
    }
}

impl ListCodec {
    pub fn save<W: RdbWriter>(val: &ListValue, w: &mut W) {
        w.write_len(val.len() as u64);
        for ele in val.iter() {
            w.write_string(ele);
        }
    }

    pub fn load(buf: &[u8], pos: &mut usize, type_byte: u8) -> Option<VecDeque<Bytes>> {
        match type_byte {
            RDB_TYPE_LIST => {
                let (len, encoded) = load_len(buf, pos)?;
                if encoded {
                    return None;
                }
                let mut list = VecDeque::with_capacity(len as usize);
                for _ in 0..len {
                    list.push_back(Bytes::from(decoder::load_string(buf, pos)?));
                }
                Some(list)
            }
            RDB_TYPE_LIST_ZIPLIST => {
                let data = decoder::load_string(buf, pos)?;
                let items = decoder_compact::ziplist_decode(&data)?;
                Some(items.into_iter().map(Bytes::from).collect())
            }
            RDB_TYPE_LIST_QUICKLIST | RDB_TYPE_LIST_QUICKLIST_2 => {
                load_quicklist(buf, pos, type_byte == RDB_TYPE_LIST_QUICKLIST_2)
            }
            _ => None,
        }
    }
}

fn load_quicklist(buf: &[u8], pos: &mut usize, v2: bool) -> Option<VecDeque<Bytes>> {
    let (nodes, enc) = load_len(buf, pos)?;
    if enc {
        return None;
    }
    let mut list = VecDeque::new();
    for _ in 0..nodes {
        let container = if v2 {
            let (c, ce) = load_len(buf, pos)?;
            if ce
                || !matches!(
                    c,
                    QUICKLIST_NODE_CONTAINER_PLAIN | QUICKLIST_NODE_CONTAINER_PACKED
                )
            {
                return None;
            }
            c
        } else {
            QUICKLIST_NODE_CONTAINER_PACKED
        };
        let data = load_quicklist_node(buf, pos)?;
        if container == QUICKLIST_NODE_CONTAINER_PLAIN {
            list.push_back(Bytes::from(data));
            continue;
        }
        let items = if v2 {
            decoder_compact::listpack_decode(&data)?
        } else {
            decoder_compact::ziplist_decode(&data)?
        };
        for item in items {
            list.push_back(Bytes::from(item));
        }
    }
    Some(list)
}

fn load_quicklist_node(buf: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    // Nodes use ordinary RDB string encodings, including LZF and plain integers.
    decoder::load_string(buf, pos).filter(|data| !data.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::foundation::io::persistence::codec::types::save_len;

    fn enc_string(s: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        save_len(&mut out, s.len() as u64);
        out.extend_from_slice(s);
        out
    }

    fn literal_lzf(data: &[u8]) -> Vec<u8> {
        let compressed: Vec<u8> = data
            .chunks(32)
            .flat_map(|chunk| std::iter::once((chunk.len() - 1) as u8).chain(chunk.iter().copied()))
            .collect();
        let mut out = vec![0xc3];
        save_len(&mut out, compressed.len() as u64);
        save_len(&mut out, data.len() as u64);
        out.extend_from_slice(&compressed);
        out
    }

    #[test]
    fn quicklist_encoded_nodes_decode_both_packed_formats_and_plain_values() {
        let ziplist = vec![17, 0, 0, 0, 13, 0, 0, 0, 2, 0, 0, 1, b'x', 3, 1, b'y', 255];
        let listpack = decoder_compact::listpack_encode(&[b"x".to_vec(), b"y".to_vec()]);
        for (kind, container, payload, expected) in [
            (
                RDB_TYPE_LIST_QUICKLIST,
                QUICKLIST_NODE_CONTAINER_PACKED,
                literal_lzf(&ziplist),
                vec![b"x".to_vec(), b"y".to_vec()],
            ),
            (
                RDB_TYPE_LIST_QUICKLIST_2,
                QUICKLIST_NODE_CONTAINER_PACKED,
                literal_lzf(&listpack),
                vec![b"x".to_vec(), b"y".to_vec()],
            ),
            (
                RDB_TYPE_LIST_QUICKLIST_2,
                QUICKLIST_NODE_CONTAINER_PLAIN,
                vec![0xc3, 5, 0x40, 0x40, 0, b'x', 0xe0, 54, 0],
                vec![vec![b'x'; 64]],
            ),
            (
                RDB_TYPE_LIST_QUICKLIST_2,
                QUICKLIST_NODE_CONTAINER_PLAIN,
                vec![0xc0, 42],
                vec![b"42".to_vec()],
            ),
            (
                RDB_TYPE_LIST_QUICKLIST_2,
                QUICKLIST_NODE_CONTAINER_PLAIN,
                vec![0xc1, 0x2e, 0xfb],
                vec![b"-1234".to_vec()],
            ),
            (
                RDB_TYPE_LIST_QUICKLIST_2,
                QUICKLIST_NODE_CONTAINER_PLAIN,
                vec![0xc2, 0x40, 0xe2, 1, 0],
                vec![b"123456".to_vec()],
            ),
        ] {
            let mut buf = vec![1];
            if kind == RDB_TYPE_LIST_QUICKLIST_2 {
                save_len(&mut buf, container);
            }
            buf.extend_from_slice(&payload);
            let mut pos = 0;
            let list =
                ListCodec::load(&buf, &mut pos, kind).expect("encoded quicklist node must decode");
            assert_eq!(
                list,
                expected
                    .into_iter()
                    .map(Bytes::from)
                    .collect::<VecDeque<_>>()
            );
            assert_eq!(pos, buf.len());
        }
    }

    #[test]
    fn quicklist_encoded_nodes_reject_invalid_container_and_payloads() {
        let packed = decoder_compact::listpack_encode(&[b"x".to_vec()]);
        for (container, payload) in [
            (3, enc_string(&packed)),
            (QUICKLIST_NODE_CONTAINER_PACKED, literal_lzf(b"bad")),
            (QUICKLIST_NODE_CONTAINER_PLAIN, vec![0xc3, 1, 1, 0x20]),
            (QUICKLIST_NODE_CONTAINER_PLAIN, vec![0xc3, 0, 0]),
            (QUICKLIST_NODE_CONTAINER_PLAIN, vec![0xc4]),
        ] {
            let mut buf = vec![1];
            save_len(&mut buf, container);
            buf.extend_from_slice(&payload);
            assert!(ListCodec::load(&buf, &mut 0, RDB_TYPE_LIST_QUICKLIST_2).is_none());
        }
        let encoded = literal_lzf(&packed);
        for end in 0..encoded.len() {
            let mut buf = vec![1, QUICKLIST_NODE_CONTAINER_PACKED as u8];
            buf.extend_from_slice(&encoded[..end]);
            assert!(ListCodec::load(&buf, &mut 0, RDB_TYPE_LIST_QUICKLIST_2).is_none());
        }
    }

    #[test]
    fn load_list_rejects_encoded_length() {
        let buf = vec![0xC0u8];
        let mut pos = 0;
        assert!(ListCodec::load(&buf, &mut pos, RDB_TYPE_LIST).is_none());
    }

    #[test]
    fn load_quicklist_v2_plain_node_passes_through_bytes() {
        // v2: 1 node, container=PLAIN, plain string
        let mut buf = Vec::new();
        save_len(&mut buf, 1); // 1 node
        save_len(&mut buf, QUICKLIST_NODE_CONTAINER_PLAIN); // container type
        buf.extend_from_slice(&enc_string(b"plain"));
        let mut pos = 0;
        let list = ListCodec::load(&buf, &mut pos, RDB_TYPE_LIST_QUICKLIST_2).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0], Bytes::from_static(b"plain"));
    }

    #[test]
    fn load_quicklist_v2_packed_node_decodes_listpack() {
        let items: Vec<Vec<u8>> = vec![b"x".to_vec(), b"y".to_vec()];
        let lp = decoder_compact::listpack_encode(&items);
        let mut buf = Vec::new();
        save_len(&mut buf, 1); // 1 node
        save_len(&mut buf, QUICKLIST_NODE_CONTAINER_PACKED); // container type
        buf.extend_from_slice(&enc_string(&lp));
        let mut pos = 0;
        let list = ListCodec::load(&buf, &mut pos, RDB_TYPE_LIST_QUICKLIST_2).unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0], Bytes::from_static(b"x"));
    }

    #[test]
    fn load_quicklist_v2_rejects_zero_length_node() {
        let mut buf = Vec::new();
        save_len(&mut buf, 1);
        save_len(&mut buf, QUICKLIST_NODE_CONTAINER_PLAIN);
        save_len(&mut buf, 0);
        let mut pos = 0;
        assert!(ListCodec::load(&buf, &mut pos, RDB_TYPE_LIST_QUICKLIST_2).is_none());
    }

    #[test]
    fn load_quicklist_v2_accepts_integer_encoded_plain_node() {
        let mut buf = Vec::new();
        save_len(&mut buf, 1);
        save_len(&mut buf, QUICKLIST_NODE_CONTAINER_PLAIN);
        buf.push(
            (crate::foundation::io::persistence::codec::types::RDB_ENCVAL << 6)
                | crate::foundation::io::persistence::codec::types::RDB_ENC_INT8,
        );
        buf.push(1);
        let mut pos = 0;
        let list = ListCodec::load(&buf, &mut pos, RDB_TYPE_LIST_QUICKLIST_2).unwrap();
        assert_eq!(list, VecDeque::from([Bytes::from_static(b"1")]));
        assert_eq!(pos, buf.len());
    }

    #[test]
    fn load_list_unknown_type_byte_returns_none() {
        let mut pos = 0;
        assert!(ListCodec::load(&[], &mut pos, 99).is_none());
    }
}
