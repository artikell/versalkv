use super::cell::{Budget, Cell};
use crate::state::RdbState;

pub(super) enum MetadataValue<'a> {
    Bytes(&'a [u8]),
    Number(u64),
}

pub(super) struct Metadata<'a> {
    pub kind: &'static str,
    pub key: &'a [u8],
    pub value: MetadataValue<'a>,
}

impl Metadata<'_> {
    pub fn column(&self, name: &str, budget: &mut Budget) -> Result<Cell, String> {
        match name {
            "type" => budget.text(self.kind),
            "key" => budget.binary_text(self.key),
            "value" => match self.value {
                MetadataValue::Bytes(value) => budget.binary_text(value),
                MetadataValue::Number(value) => budget.text(&value.to_string()),
            },
            _ => Err("Unknown metadata column".into()),
        }
    }
}

/// Summary properties follow the AUX rows, which retain their original file order.
pub(super) fn summary(state: &RdbState, physical_bytes: u64) -> [Metadata<'_>; 10] {
    let databases = state
        .type_counts
        .iter()
        .filter(|counts| counts.iter().any(|count| *count != 0))
        .count() as u64;
    [
        ("version", MetadataValue::Number(state.rdbver)),
        (
            "signature",
            MetadataValue::Bytes(state.signature.as_bytes()),
        ),
        ("physical_bytes", MetadataValue::Number(physical_bytes)),
        ("logical_bytes", MetadataValue::Number(state.final_offset)),
        ("keys", MetadataValue::Number(state.keys)),
        ("expires", MetadataValue::Number(state.expires)),
        (
            "already_expired",
            MetadataValue::Number(state.already_expired),
        ),
        ("databases", MetadataValue::Number(databases)),
        ("functions", MetadataValue::Number(state.functions)),
        ("lua_scripts", MetadataValue::Number(state.lua_scripts)),
    ]
    .map(|(key, value)| Metadata {
        kind: "rdb",
        key: key.as_bytes(),
        value,
    })
}
