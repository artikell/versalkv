use versal::foundation::io::store::Robj;

/// A borrowed, complete key record before the scanner releases its decoded value.
pub struct RdbRecord<'a> {
    pub record_id: u64,
    pub db: u64,
    pub key: &'a [u8],
    pub object_type: u8,
    pub value: &'a Robj,
    pub expire_at_ms: Option<i64>,
    pub analysis_time_ms: i64,
    pub offset: u64,
    pub rdb_bytes: u64,
    pub key_bytes: u64,
    pub value_bytes: u64,
}

#[cfg(test)]
pub type RecordVisitor<'a> = dyn FnMut(&RdbRecord<'_>) -> Result<(), String> + 'a;

pub enum ScanEvent<'a> {
    Record(RdbRecord<'a>),
    Aux { key: &'a [u8], value: &'a [u8] },
}

pub type ScanVisitor<'a> = dyn FnMut(ScanEvent<'_>) -> Result<(), String> + 'a;
