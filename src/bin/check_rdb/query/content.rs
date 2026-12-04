use versal::foundation::io::protocol::serializer::format_double;
use versal::foundation::io::store::structure::hash::listpack_values;
use versal::foundation::io::store::Robj;

const LENGTH_OVERFLOW: &str = "Decoded value content length overflow";

/// Measure decoded user content without RDB or container structure overhead.
pub(super) fn value_length(value: &Robj) -> Result<u64, String> {
    match value {
        Robj::StrInt(_) | Robj::StrEmbstr(_) | Robj::StrRaw(_) => Ok(value.as_bytes().len() as u64),
        Robj::ListQuicklist(list) => sum_lengths(list.iter().map(|value| value.len())),
        Robj::ListListpack(list) => packed_length(list.raw_bytes()),
        Robj::HashHashtable(hash) => sum_lengths(
            hash.data
                .iter()
                .flat_map(|(field, value)| [field.len(), value.len()]),
        ),
        Robj::HashListpack(hash) => packed_length(hash.raw_bytes()),
        Robj::SetHashtable(set) => sum_lengths(set.data.keys().map(|member| member.len())),
        Robj::SetIntset(set) => sum_lengths(set.iter().map(|value| value.to_string().len())),
        Robj::SetListpack(set) => packed_length(set.raw_bytes()),
        Robj::ZSetSkiplist(zset) => sum_lengths(
            zset.dict()
                .iter()
                .flat_map(|(member, score)| [member.len(), format_double(*score).len()]),
        ),
        Robj::ZSetListpack(zset) => {
            let mut values = listpack_values(zset.raw_bytes());
            let mut total = 0u64;
            while let Some(member) = values.next() {
                let member = member.ok_or("Invalid sorted-set listpack member")?;
                let score = values
                    .next()
                    .flatten()
                    .ok_or("Missing sorted-set listpack score")?;
                let score = std::str::from_utf8(&score)
                    .map_err(|_| "Invalid sorted-set score text")?
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| "Invalid sorted-set score")?;
                if score.is_nan() {
                    return Err("Invalid sorted-set NaN score".into());
                }
                total = add_length(total, member.len())?;
                total = add_length(total, format_double(score).len())?;
            }
            Ok(total)
        }
        Robj::StreamListpack(stream) => sum_lengths(
            stream
                .iter()
                .flat_map(|(_, fields)| fields.iter())
                .flat_map(|(field, value)| [field.len(), value.len()]),
        ),
        Robj::StreamRadix(_) => Err("Unsupported stream content representation".into()),
        Robj::PathHash(hash) => hash.iter().try_fold(0u64, |total, (path, payload)| {
            let total = add_length(total, path.len())?;
            add_length(
                total,
                payload.content_bytes().ok_or("Invalid path-hash content")?,
            )
        }),
    }
}

fn sum_lengths(mut lengths: impl Iterator<Item = usize>) -> Result<u64, String> {
    lengths.try_fold(0u64, add_length)
}

fn packed_length(bytes: &[u8]) -> Result<u64, String> {
    listpack_values(bytes).try_fold(0u64, |total, value| {
        add_length(total, value.ok_or("Invalid listpack content")?.len())
    })
}

fn add_length(total: u64, length: usize) -> Result<u64, String> {
    total
        .checked_add(length as u64)
        .ok_or_else(|| LENGTH_OVERFLOW.into())
}
