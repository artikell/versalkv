pub(super) const DATA_COLUMNS: &[&str] = &[
    "record_id",
    "db",
    "key",
    "key_raw",
    "type",
    "encoding",
    "value",
    "elements",
    "expire_at_ms",
    "ttl_ms",
    "expired",
    "rdb_bytes",
    "source_rdb_bytes",
    "key_bytes",
    "offset",
];

pub(super) const META_COLUMNS: &[&str] = &["type", "key", "value"];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Table {
    Data,
    Meta,
}

impl Table {
    pub fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Data => DATA_COLUMNS,
            Self::Meta => META_COLUMNS,
        }
    }

    pub fn column_index(self, index: usize) -> usize {
        match self {
            Self::Data => index,
            Self::Meta => DATA_COLUMNS.len() + index,
        }
    }
}

pub(super) fn column_name(index: usize) -> &'static str {
    if index < DATA_COLUMNS.len() {
        DATA_COLUMNS[index]
    } else {
        META_COLUMNS[index - DATA_COLUMNS.len()]
    }
}
