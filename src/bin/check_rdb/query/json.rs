mod stream;
mod writer;

use std::borrow::Cow;
use std::fmt::Write;
use std::sync::Arc;

use versal::foundation::io::store::structure::hash::listpack_values;
use versal::foundation::io::store::structure::path_hash::PathHash;
use versal::foundation::io::store::Robj;
use versal::foundation::memory::value::{HashOps, ListOps, SetOps, ZSetOps};

use super::cell::{Budget, JSON_OVERHEAD};
use writer::{NumberBuffer, Writer};

// The existing listpack iterator allocates at most 32 decimal bytes per integer.
const DECIMAL_CAPACITY: usize = 32;

pub(super) fn encode(value: &Robj, budget: &mut Budget) -> Result<Arc<String>, String> {
    budget.charge(JSON_OVERHEAD)?;
    let mut writer = Writer::new(budget);
    writer.temporary(|writer| writer.value(value))?;
    Ok(Arc::new(writer.output))
}

impl Writer<'_> {
    fn value(&mut self, value: &Robj) -> Result<(), String> {
        match value {
            Robj::StrInt(_) | Robj::StrEmbstr(_) | Robj::StrRaw(_) => self.leaf(value.as_bytes()),
            Robj::ListQuicklist(list) => {
                self.raw("[")?;
                for (index, value) in list.iter().enumerate() {
                    self.separator(index)?;
                    self.leaf(value)?;
                }
                self.raw("]")
            }
            Robj::ListListpack(list) => self.packed_list(list.raw_bytes(), ListOps::len(list)),
            Robj::SetHashtable(set) => self.set(
                set.data
                    .keys()
                    .map(|member| Some(Cow::Borrowed(member.as_ref()))),
                set.data.len(),
                0,
            ),
            Robj::SetListpack(set) => self.set(
                listpack_values(set.raw_bytes()),
                SetOps::len(set),
                DECIMAL_CAPACITY,
            ),
            Robj::SetIntset(set) => {
                let mut members = Vec::new();
                for value in set.iter() {
                    self.reserve_item(&mut members)?;
                    let mut buffer = NumberBuffer::new();
                    write!(&mut buffer, "{value}")
                        .map_err(|_| "JSON integer formatting overflow")?;
                    let mut bytes = Vec::new();
                    self.budget.charge(buffer.as_str().len())?;
                    bytes
                        .try_reserve_exact(buffer.as_str().len())
                        .map_err(|_| "Unable to allocate JSON integer")?;
                    self.budget
                        .charge(bytes.capacity().saturating_sub(buffer.as_str().len()))?;
                    bytes.extend_from_slice(buffer.as_str().as_bytes());
                    members.push(Cow::Owned(bytes));
                }
                self.sorted_set(members)
            }
            Robj::HashHashtable(hash) => self.hash(
                hash.data.iter().map(|(field, value)| {
                    Some((Cow::Borrowed(field.as_ref()), Cow::Borrowed(value.as_ref())))
                }),
                hash.data.len(),
                0,
            ),
            Robj::HashListpack(hash) => {
                let mut values = listpack_values(hash.raw_bytes());
                let pairs = std::iter::from_fn(move || {
                    let field = values.next()?;
                    Some(field.zip(values.next().flatten()))
                });
                self.hash(pairs, HashOps::len(hash), DECIMAL_CAPACITY * 2)
            }
            Robj::ZSetSkiplist(zset) => {
                let mut entries = Vec::new();
                for (member, score) in zset.dict().iter() {
                    validate_score(*score)?;
                    self.push(&mut entries, (Cow::Borrowed(member.as_ref()), *score))?;
                }
                self.sorted_zset(entries)
            }
            Robj::ZSetListpack(zset) => {
                let mut values = listpack_values(zset.raw_bytes());
                let mut entries = Vec::new();
                for _ in 0..ZSetOps::len(zset) {
                    self.reserve_item(&mut entries)?;
                    let member = self.packed_next(&mut values)?;
                    let score_text = self.packed_next(&mut values)?;
                    let score = std::str::from_utf8(&score_text)
                        .map_err(|_| "Invalid sorted-set score text")?
                        .trim()
                        .parse::<f64>()
                        .map_err(|_| "Invalid sorted-set score")?;
                    validate_score(score)?;
                    if let Cow::Owned(bytes) = score_text {
                        let capacity = bytes.capacity();
                        drop(bytes);
                        self.budget.release(capacity)?;
                    }
                    entries.push((member, score));
                }
                self.sorted_zset(entries)
            }
            Robj::PathHash(hash) => self.path_hash(hash),
            Robj::StreamListpack(stream) => self.stream(stream),
            Robj::StreamRadix(_) => Err("Unsupported stream JSON representation".into()),
        }
    }

    fn packed_next<'a>(
        &mut self,
        values: &mut impl Iterator<Item = Option<Cow<'a, [u8]>>>,
    ) -> Result<Cow<'a, [u8]>, String> {
        self.budget.charge(DECIMAL_CAPACITY)?;
        let value = values
            .next()
            .flatten()
            .ok_or("Invalid JSON listpack value")?;
        self.settle_decimal_capacity(value, DECIMAL_CAPACITY)
    }

    fn settle_decimal_capacity<'a>(
        &mut self,
        value: Cow<'a, [u8]>,
        prepaid: usize,
    ) -> Result<Cow<'a, [u8]>, String> {
        let capacity = match &value {
            Cow::Borrowed(_) => 0,
            Cow::Owned(bytes) => bytes.capacity(),
        };
        if capacity < prepaid {
            self.budget.release(prepaid - capacity)?;
        } else {
            self.budget.charge(capacity - prepaid)?;
        }
        Ok(value)
    }

    fn packed_list(&mut self, bytes: &[u8], length: usize) -> Result<(), String> {
        self.raw("[")?;
        let mut values = listpack_values(bytes);
        for index in 0..length {
            self.temporary(|writer| {
                let value = writer.packed_next(&mut values)?;
                writer.separator(index)?;
                writer.leaf(&value)
            })?;
        }
        self.raw("]")
    }

    fn set<'a>(
        &mut self,
        mut values: impl Iterator<Item = Option<Cow<'a, [u8]>>>,
        length: usize,
        prepaid: usize,
    ) -> Result<(), String> {
        let mut members = Vec::new();
        for _ in 0..length {
            self.reserve_item(&mut members)?;
            self.budget.charge(prepaid)?;
            let member = values.next().flatten().ok_or("Invalid JSON set member")?;
            let member = self.settle_decimal_capacity(member, prepaid)?;
            members.push(member);
        }
        self.sorted_set(members)
    }

    fn sorted_set(&mut self, mut members: Vec<Cow<'_, [u8]>>) -> Result<(), String> {
        members.sort_unstable_by(|left, right| left.as_ref().cmp(right.as_ref()));
        self.raw("[")?;
        for (index, member) in members.iter().enumerate() {
            self.separator(index)?;
            self.leaf(member)?;
        }
        self.raw("]")
    }

    fn hash<'a>(
        &mut self,
        values: impl Iterator<Item = Option<(Cow<'a, [u8]>, Cow<'a, [u8]>)>>,
        length: usize,
        prepaid: usize,
    ) -> Result<(), String> {
        self.temporary(|writer| writer.hash_entries(values, length, prepaid))
    }

    fn hash_entries<'a>(
        &mut self,
        mut values: impl Iterator<Item = Option<(Cow<'a, [u8]>, Cow<'a, [u8]>)>>,
        length: usize,
        prepaid: usize,
    ) -> Result<(), String> {
        let mut entries = Vec::new();
        let mut has_binary_field = false;
        for _ in 0..length {
            self.reserve_item(&mut entries)?;
            self.budget.charge(prepaid)?;
            let (field, value) = values.next().flatten().ok_or("Invalid JSON hash entry")?;
            let field = self.settle_decimal_capacity(field, prepaid / 2)?;
            let value = self.settle_decimal_capacity(value, prepaid / 2)?;
            has_binary_field |= std::str::from_utf8(&field).is_err();
            entries.push((field, value));
        }
        entries.sort_unstable_by(|left, right| left.0.as_ref().cmp(right.0.as_ref()));
        self.raw(if has_binary_field {
            "{\"$entries\":["
        } else {
            "{"
        })?;
        for (index, (field, value)) in entries.iter().enumerate() {
            self.separator(index)?;
            self.mapping_key(field, has_binary_field)?;
            self.leaf(value)?;
            if has_binary_field {
                self.raw("]")?;
            }
        }
        self.raw(if has_binary_field { "]}" } else { "}" })
    }

    fn mapping_key(&mut self, key: &[u8], is_binary_mapping: bool) -> Result<(), String> {
        if is_binary_mapping {
            self.raw("[")?;
        }
        self.leaf(key)?;
        self.raw(if is_binary_mapping { "," } else { ":" })
    }

    fn path_hash(&mut self, hash: &PathHash) -> Result<(), String> {
        // OrderedPaths already exposes ascending raw binary paths.
        let has_binary_path = hash
            .iter()
            .any(|(path, _)| std::str::from_utf8(path).is_err());
        self.raw(if has_binary_path {
            "{\"$entries\":["
        } else {
            "{"
        })?;
        for (index, (path, payload)) in hash.iter().enumerate() {
            self.separator(index)?;
            self.mapping_key(path, has_binary_path)?;
            self.hash(payload.iter(), payload.len(), DECIMAL_CAPACITY * 2)?;
            if has_binary_path {
                self.raw("]")?;
            }
        }
        self.raw(if has_binary_path { "]}" } else { "}" })
    }

    fn sorted_zset(&mut self, mut entries: Vec<(Cow<'_, [u8]>, f64)>) -> Result<(), String> {
        entries.sort_unstable_by(|left, right| {
            left.1
                .partial_cmp(&right.1)
                .expect("Scores were checked for NaN")
                .then_with(|| left.0.as_ref().cmp(right.0.as_ref()))
        });
        self.raw("[")?;
        for (index, (member, score)) in entries.iter().enumerate() {
            self.separator(index)?;
            self.raw("{\"member\":")?;
            self.leaf(member)?;
            self.raw(",\"score\":")?;
            self.score(*score)?;
            self.raw("}")?;
        }
        self.raw("]")
    }

    fn score(&mut self, score: f64) -> Result<(), String> {
        validate_score(score)?;
        if score.is_infinite() {
            self.string(if score.is_sign_negative() {
                "-inf"
            } else {
                "inf"
            })
        } else if score == 0.0 {
            self.raw("0")
        } else if score == score.trunc() && score.abs() < 1e17 {
            self.number(score as i64)
        } else {
            self.number(score)
        }
    }
}

fn validate_score(score: f64) -> Result<(), String> {
    if score.is_nan() {
        Err("Invalid sorted-set NaN score".into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
