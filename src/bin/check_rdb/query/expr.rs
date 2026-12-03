use super::cell::{arithmetic, Budget, Cell, JSON_OVERHEAD};
use super::metadata::Metadata;
use super::schema::column_name;
use crate::record::RdbRecord;
use sqlparser::ast::{BinaryOperator as Op, UnaryOperator};
use std::cmp::Ordering;
use std::sync::Arc;

/// Record-bound operators share registration and grouping rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordOperator {
    Value,
    ValueLength,
    ValueBytes,
}

impl RecordOperator {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "value" => Some(Self::Value),
            "value_length" => Some(Self::ValueLength),
            "value_bytes" => Some(Self::ValueBytes),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Value => "value",
            Self::ValueLength => "value_length",
            Self::ValueBytes => "value_bytes",
        }
    }

    pub fn argument_count(self) -> usize {
        match self {
            Self::Value | Self::ValueLength | Self::ValueBytes => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Function {
    Record(RecordOperator),
    SplitPart,
    Substr,
    Length,
    Hex,
    Coalesce,
    Round,
    AnalysisTime,
    CastText,
    CastInteger,
    CastDouble,
}

#[derive(Debug, Clone)]
pub(super) enum Node {
    Constant(Cell),
    Column(usize),
    Group(usize),
    Aggregate(usize),
    Unary(UnaryOperator, Box<Node>),
    Binary(Op, Box<Node>, Box<Node>),
    IsNull(Box<Node>, bool),
    Like(Box<Node>, Box<Node>, bool),
    In(Box<Node>, Vec<Node>, bool),
    Between(Box<Node>, Box<Node>, Box<Node>, bool),
    Call(Function, Vec<Node>),
    Case(Option<Box<Node>>, Vec<(Node, Node)>, Option<Box<Node>>),
}

// Group coverage compares typed expressions, not SQL numeric value equality.
impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Constant(a), Self::Constant(b)) => {
                std::mem::discriminant(a) == std::mem::discriminant(b) && a == b
            }
            (Self::Column(a), Self::Column(b))
            | (Self::Group(a), Self::Group(b))
            | (Self::Aggregate(a), Self::Aggregate(b)) => a == b,
            (Self::Unary(op, a), Self::Unary(other_op, b)) => op == other_op && a == b,
            (Self::Binary(op, a, b), Self::Binary(other_op, c, d)) => {
                op == other_op && a == c && b == d
            }
            (Self::IsNull(a, flag), Self::IsNull(b, other_flag)) => a == b && flag == other_flag,
            (Self::Like(a, b, flag), Self::Like(c, d, other_flag)) => {
                a == c && b == d && flag == other_flag
            }
            (Self::In(a, args, flag), Self::In(b, other_args, other_flag)) => {
                a == b && args == other_args && flag == other_flag
            }
            (Self::Between(a, b, c, flag), Self::Between(d, e, f, other_flag)) => {
                a == d && b == e && c == f && flag == other_flag
            }
            (Self::Call(function, args), Self::Call(other_function, other_args)) => {
                function == other_function && args == other_args
            }
            (Self::Case(a, cases, fallback), Self::Case(b, other_cases, other_fallback)) => {
                a == b && cases == other_cases && fallback == other_fallback
            }
            _ => false,
        }
    }
}

impl Eq for Node {}

impl Node {
    pub fn children_mut(&mut self) -> Vec<&mut Node> {
        match self {
            Self::Unary(_, node) | Self::IsNull(node, _) => vec![node],
            Self::Binary(_, a, b) | Self::Like(a, b, _) => vec![a, b],
            Self::In(node, args, _) => std::iter::once(node.as_mut())
                .chain(args.iter_mut())
                .collect(),
            Self::Between(a, b, c, _) => vec![a, b, c],
            Self::Call(_, args) => args.iter_mut().collect(),
            Self::Case(operand, cases, fallback) => operand
                .iter_mut()
                .map(Box::as_mut)
                .chain(cases.iter_mut().flat_map(|(a, b)| [a, b]))
                .chain(fallback.iter_mut().map(Box::as_mut))
                .collect(),
            _ => Vec::new(),
        }
    }

    pub fn cover_groups(&mut self, groups: &[Node]) -> Result<(), String> {
        if let Some(index) = groups.iter().position(|group| group == self) {
            *self = Self::Group(index);
            return Ok(());
        }
        if let Self::Column(index) = self {
            return Err(format!(
                "Non-aggregate column {} is not covered by GROUP BY",
                column_name(*index)
            ));
        }
        if let Self::Call(Function::Record(operator), _) = self {
            return Err(format!(
                "Non-aggregate operator {} is not covered by GROUP BY",
                operator.name()
            ));
        }
        for child in self.children_mut() {
            child.cover_groups(groups)?;
        }
        Ok(())
    }
}

pub(super) struct Eval<'a, 'r> {
    pub source: RowSource<'a, 'r>,
    pub groups: &'a [Cell],
    pub aggregates: &'a [Cell],
    pub analysis_time_ms: i64,
    pub budget: Budget,
    pub value_length: Option<u64>,
    pub value_json: Option<Arc<String>>,
}

pub(super) enum RowSource<'a, 'r> {
    Data(&'a RdbRecord<'r>),
    Meta(Metadata<'r>),
    Group,
}

impl Eval<'_, '_> {
    pub fn eval(&mut self, node: &Node) -> Result<Cell, String> {
        let remaining = self.budget.remaining();
        let cached_bytes = self.cached_json_bytes();
        let result = self.eval_inner(node);
        // Inner temporaries are gone; preserve the result, new cache and live parent values.
        let retained_bytes = result.as_ref().map_or(0, Cell::unshared_payload_bytes)
            + self.cached_json_bytes()
            - cached_bytes;
        let released_bytes = remaining
            .checked_sub(self.budget.remaining())
            .and_then(|allocated| allocated.checked_sub(retained_bytes))
            .ok_or("Invalid query expression memory budget")?;
        self.budget.release(released_bytes)?;
        result
    }

    fn cached_json_bytes(&self) -> usize {
        self.value_json
            .as_ref()
            .map_or(0, |value| value.capacity() + JSON_OVERHEAD)
    }

    fn eval_inner(&mut self, node: &Node) -> Result<Cell, String> {
        match node {
            Node::Constant(value) => self.budget.copy(value),
            Node::Column(index) => self.column(*index),
            Node::Group(index) => self.budget.copy(&self.groups[*index]),
            Node::Aggregate(index) => self.budget.copy(&self.aggregates[*index]),
            Node::Unary(op, node) => {
                let value = self.eval(node)?;
                if value.is_null() {
                    return Ok(value);
                }
                match op {
                    UnaryOperator::Not => Ok(Cell::boolean(value.truth()?.map(|value| !value))),
                    UnaryOperator::Plus => {
                        value.number()?;
                        Ok(value)
                    }
                    UnaryOperator::Minus => match value {
                        Cell::Int(value) => value
                            .checked_neg()
                            .map(Cell::Int)
                            .ok_or_else(|| "Integer overflow".into()),
                        value => Cell::float(-value.number()?),
                    },
                    _ => Err("Unsupported unary operator".into()),
                }
            }
            Node::Binary(op, left, right) => self.binary(op, left, right),
            Node::IsNull(node, negated) => {
                Ok(Cell::Int(i64::from(self.eval(node)?.is_null() != *negated)))
            }
            Node::Like(node, pattern, negated) => {
                let value = self.eval(node)?;
                let pattern = self.eval(pattern)?;
                if value.is_null() || pattern.is_null() {
                    return Ok(Cell::Null);
                }
                Ok(Cell::Int(i64::from(
                    like(value.text()?, pattern.text()?)? != *negated,
                )))
            }
            Node::In(node, list, negated) => {
                let value = self.eval(node)?;
                if value.is_null() {
                    return Ok(Cell::Null);
                }
                let mut has_null = false;
                for item in list {
                    let item = self.eval(item)?;
                    let is_match = if item.is_null() {
                        has_null = true;
                        false
                    } else {
                        value.compare(&item)? == Ordering::Equal
                    };
                    let released_bytes = item.unshared_payload_bytes();
                    drop(item);
                    self.budget.release(released_bytes)?;
                    if is_match {
                        return Ok(Cell::Int(i64::from(!negated)));
                    }
                }
                Ok(Cell::boolean(if has_null { None } else { Some(*negated) }))
            }
            Node::Between(node, low, high, negated) => {
                let value = self.eval(node)?;
                let low = self.eval(low)?;
                let high = self.eval(high)?;
                let a = comparison(&Op::GtEq, &value, &low)?.truth()?;
                let b = comparison(&Op::LtEq, &value, &high)?.truth()?;
                Ok(Cell::boolean(and(a, b).map(|value| value != *negated)))
            }
            Node::Call(Function::Coalesce, args) => {
                for arg in args {
                    let value = self.eval(arg)?;
                    if !value.is_null() {
                        return Ok(value);
                    }
                }
                Ok(Cell::Null)
            }
            Node::Call(function, args) => {
                self.budget
                    .charge(args.len() * std::mem::size_of::<Cell>())?;
                let mut values = Vec::with_capacity(args.len());
                for arg in args {
                    values.push(self.eval(arg)?);
                }
                self.call(function, values)
            }
            Node::Case(operand, cases, fallback) => {
                let operand = operand.as_ref().map(|node| self.eval(node)).transpose()?;
                for (condition, result) in cases {
                    let condition = self.eval(condition)?;
                    let is_match = match &operand {
                        Some(value) => comparison(&Op::Eq, value, &condition)?.truth()?,
                        None => condition.truth()?,
                    };
                    let released_bytes = condition.unshared_payload_bytes();
                    drop(condition);
                    self.budget.release(released_bytes)?;
                    if is_match == Some(true) {
                        return self.eval(result);
                    }
                }
                fallback
                    .as_ref()
                    .map_or(Ok(Cell::Null), |node| self.eval(node))
            }
        }
    }

    fn column(&mut self, index: usize) -> Result<Cell, String> {
        let record = match &self.source {
            RowSource::Data(record) => *record,
            RowSource::Meta(metadata) => {
                return metadata.column(column_name(index), &mut self.budget)
            }
            RowSource::Group => return Err("Record column used outside a row".into()),
        };
        match column_name(index) {
            "key" => match std::str::from_utf8(record.key) {
                Ok(key) => self.budget.text(key),
                Err(_) => Ok(Cell::Null),
            },
            "key_raw" => self.budget.bytes(record.key),
            "type" => self.budget.text(record.value.type_name()),
            "encoding" => self.budget.text(encoding(record.object_type)?),
            "elements" if record.value.is_string() => Ok(Cell::Int(1)),
            "elements" => Cell::integer(match record.value.as_collection() {
                Some(collection) => collection.len() as u64,
                None => record.value.stream_len() as u64,
            }),
            "expire_at_ms" => Ok(record.expire_at_ms.map_or(Cell::Null, Cell::Int)),
            "ttl_ms" => record.expire_at_ms.map_or(Ok(Cell::Null), |time| {
                time.checked_sub(self.analysis_time_ms)
                    .map(Cell::Int)
                    .ok_or_else(|| "TTL integer overflow".into())
            }),
            "expired" => Ok(Cell::Int(i64::from(
                record
                    .expire_at_ms
                    .is_some_and(|time| time < self.analysis_time_ms),
            ))),
            name => Cell::integer(match name {
                "record_id" => record.record_id,
                "db" => record.db,
                "offset" => record.offset,
                "rdb_bytes" | "source_rdb_bytes" => record.rdb_bytes,
                "key_bytes" => record.key_bytes,
                _ => return Err("Unknown record column".into()),
            }),
        }
    }

    fn record_operator(
        &mut self,
        operator: RecordOperator,
        arguments: &[Cell],
    ) -> Result<Cell, String> {
        if arguments.len() != operator.argument_count() {
            return Err(format!("Invalid argument count for {}", operator.name()));
        }
        let RowSource::Data(record) = &self.source else {
            return Err("Record operator used outside a data row".into());
        };
        match operator {
            RecordOperator::Value => {
                if self.value_json.is_none() {
                    self.value_json = Some(super::json::encode(record.value, &mut self.budget)?);
                }
                match &self.value_json {
                    Some(value) => Ok(Cell::Json(Arc::clone(value))),
                    None => Err("Missing encoded JSON value".into()),
                }
            }
            RecordOperator::ValueLength => {
                let length = match self.value_length {
                    Some(length) => length,
                    None => {
                        let length = super::content::value_length(record.value)?;
                        self.value_length = Some(length);
                        length
                    }
                };
                Cell::integer(length)
            }
            RecordOperator::ValueBytes => Cell::integer(record.value_bytes),
        }
    }

    fn binary(&mut self, op: &Op, left: &Node, right: &Node) -> Result<Cell, String> {
        let left = self.eval(left)?;
        if matches!(op, Op::And | Op::Or) {
            let a = left.truth()?;
            if (*op == Op::And && a == Some(false)) || (*op == Op::Or && a == Some(true)) {
                return Ok(Cell::boolean(a));
            }
            let b = self.eval(right)?.truth()?;
            return Ok(Cell::boolean(if *op == Op::And {
                and(a, b)
            } else {
                or(a, b)
            }));
        }
        let right = self.eval(right)?;
        if *op == Op::StringConcat {
            if left.is_null() || right.is_null() {
                return Ok(Cell::Null);
            }
            match (&left, &right) {
                (Cell::Bytes(a), Cell::Bytes(b)) => {
                    self.budget.charge(
                        a.len()
                            .checked_add(b.len())
                            .ok_or("Query memory budget exceeded")?,
                    )?;
                    let mut value = Vec::with_capacity(a.len() + b.len());
                    value.extend_from_slice(a);
                    value.extend_from_slice(b);
                    Ok(Cell::Bytes(value))
                }
                _ => {
                    let a = left.text()?;
                    let b = right.text()?;
                    self.budget.charge(
                        a.len()
                            .checked_add(b.len())
                            .ok_or("Query memory budget exceeded")?,
                    )?;
                    let mut value = String::with_capacity(a.len() + b.len());
                    value.push_str(a);
                    value.push_str(b);
                    Ok(Cell::Text(value))
                }
            }
        } else if matches!(
            op,
            Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq
        ) {
            comparison(op, &left, &right)
        } else {
            arithmetic(op, left, right)
        }
    }

    fn call(&mut self, function: &Function, values: Vec<Cell>) -> Result<Cell, String> {
        match function {
            Function::Record(operator) => return self.record_operator(*operator, &values),
            Function::AnalysisTime => return Ok(Cell::Int(self.analysis_time_ms)),
            _ => {}
        }
        if values.iter().any(Cell::is_null) {
            return Ok(Cell::Null);
        }
        let value = &values[0];
        match function {
            Function::Length => Cell::integer(match value {
                Cell::Bytes(value) => value.len(),
                Cell::Text(value) => value.chars().count(),
                Cell::Json(value) => value.chars().count(),
                Cell::BinaryText(_) => value.text()?.chars().count(),
                _ => return Err("length requires text or bytes".into()),
            } as u64),
            Function::Hex => {
                let bytes = match value {
                    Cell::Bytes(value) | Cell::BinaryText(value) => value.as_slice(),
                    Cell::Text(value) => value.as_bytes(),
                    Cell::Json(value) => value.as_bytes(),
                    _ => return Err("hex requires text or bytes".into()),
                };
                self.budget.charge(
                    bytes
                        .len()
                        .checked_mul(2)
                        .ok_or("Query memory budget exceeded")?,
                )?;
                Ok(Cell::Text(hex::encode(bytes)))
            }
            Function::SplitPart => {
                let text = value.text()?;
                let separator = values[1].text()?;
                let part = values[2].int()?;
                if part <= 0 {
                    return Err("split_part field number must be positive".into());
                }
                let part = usize::try_from(part - 1)
                    .map_err(|_| "split_part field number is too large")?;
                self.budget.text(if separator.is_empty() {
                    if part == 0 {
                        text
                    } else {
                        ""
                    }
                } else {
                    text.split(separator).nth(part).unwrap_or("")
                })
            }
            Function::Substr => self.substr(&values),
            Function::Round => {
                let digits = if values.len() == 2 {
                    values[1].int()?
                } else {
                    0
                };
                if !(-308..=308).contains(&digits) {
                    return Err("round precision must be between -308 and 308".into());
                }
                if let Cell::Int(value) = value {
                    if digits >= 0 {
                        return Ok(Cell::Int(*value));
                    }
                }
                let scale = 10_f64.powi(digits as i32);
                let scaled = Cell::float(value.number()? * scale)?.number()?;
                Cell::float(scaled.round() / scale)
            }
            Function::CastText => match value {
                Cell::Json(_) => self.budget.copy(value),
                Cell::Text(_) | Cell::Bytes(_) | Cell::BinaryText(_) => {
                    self.budget.text(value.text()?)
                }
                _ => self.budget.text(&value.display()),
            },
            Function::CastInteger => match value {
                Cell::Int(_) => Ok(value.clone()),
                Cell::Float(value)
                    if (-9223372036854775808.0..9223372036854775808.0).contains(value) =>
                {
                    Ok(Cell::Int(value.trunc() as i64))
                }
                Cell::Float(_) => Err("Integer cast overflow".into()),
                _ => value
                    .text()?
                    .trim()
                    .parse::<i64>()
                    .map(Cell::Int)
                    .map_err(|_| "Invalid INTEGER cast".into()),
            },
            Function::CastDouble => match value {
                Cell::Int(_) | Cell::Float(_) => Cell::float(value.number()?),
                _ => Cell::float(
                    value
                        .text()?
                        .trim()
                        .parse::<f64>()
                        .map_err(|_| "Invalid DOUBLE cast")?,
                ),
            },
            Function::Coalesce | Function::AnalysisTime | Function::Record(_) => {
                Err("Invalid function evaluation".into())
            }
        }
    }

    fn substr(&mut self, values: &[Cell]) -> Result<Cell, String> {
        let start = values[1].int()?;
        let length = if values.len() == 3 {
            let length = values[2].int()?;
            if length < 0 {
                return Err("substr length must be non-negative".into());
            }
            Some(length)
        } else {
            None
        };
        // SQL positions are one-based; a start below one shortens the requested span.
        let skip = usize::try_from(start.saturating_sub(1).max(0)).unwrap_or(usize::MAX);
        let take = length
            .map(|length| {
                usize::try_from(
                    length
                        .saturating_sub(1_i64.saturating_sub(start).max(0))
                        .max(0),
                )
                .unwrap_or(usize::MAX)
            })
            .unwrap_or(usize::MAX);
        match &values[0] {
            Cell::Bytes(bytes) => {
                let from = skip.min(bytes.len());
                let to = from.saturating_add(take).min(bytes.len());
                self.budget.bytes(&bytes[from..to])
            }
            value => {
                let text = value.text()?;
                let from = text
                    .char_indices()
                    .nth(skip)
                    .map_or(text.len(), |(index, _)| index);
                let to = text[from..]
                    .char_indices()
                    .nth(take)
                    .map_or(text.len(), |(index, _)| from + index);
                self.budget.text(&text[from..to])
            }
        }
    }
}

fn and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}
fn or(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}
fn comparison(op: &Op, a: &Cell, b: &Cell) -> Result<Cell, String> {
    if a.is_null() || b.is_null() {
        return Ok(Cell::Null);
    }
    let order = a.compare(b)?;
    Ok(Cell::Int(i64::from(match op {
        Op::Eq => order == Ordering::Equal,
        Op::NotEq => order != Ordering::Equal,
        Op::Lt => order == Ordering::Less,
        Op::LtEq => order != Ordering::Greater,
        Op::Gt => order == Ordering::Greater,
        Op::GtEq => order != Ordering::Less,
        _ => return Err("Unsupported comparison".into()),
    })))
}

// Literal segments use linear string search without rescanning matched prefixes.
fn like_percent(text: &str, pattern: &str) -> bool {
    let mut parts = pattern.split('%');
    let Some(mut input) = text.strip_prefix(parts.next().unwrap_or("")) else {
        return false;
    };
    let mut parts = parts.peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            return input.strip_suffix(part).is_some();
        }
        let Some(index) = input.find(part) else {
            return false;
        };
        input = &input[index + part.len()..];
    }
    input.is_empty()
}

// Unicode wildcard retries have a linear work cap and constant auxiliary memory.
fn like(text: &str, pattern: &str) -> Result<bool, String> {
    if !pattern.contains('_') {
        return Ok(like_percent(text, pattern));
    }
    let mut work = text
        .len()
        .saturating_add(pattern.len())
        .saturating_add(1)
        .saturating_mul(16);
    let mut input = text;
    let mut rest = pattern;
    let mut retry = None;
    loop {
        if work == 0 {
            return Err("LIKE work budget exceeded".into());
        }
        work -= 1;
        if let Some(next) = rest.strip_prefix('%') {
            rest = next;
            retry = Some((input, rest));
            continue;
        }
        match (input.chars().next(), rest.chars().next()) {
            (None, None) => return Ok(true),
            (Some(a), Some(b)) if b == '_' || a == b => {
                input = &input[a.len_utf8()..];
                rest = &rest[b.len_utf8()..];
            }
            _ => {
                if let Some((previous, pattern)) = retry {
                    if let Some(next) = previous.chars().next() {
                        input = &previous[next.len_utf8()..];
                        rest = pattern;
                        retry = Some((input, rest));
                        continue;
                    }
                }
                return Ok(false);
            }
        }
    }
}

fn encoding(object_type: u8) -> Result<&'static str, String> {
    Ok(match object_type {
        0 => "string",
        1 => "list",
        2 => "set",
        3 => "zset",
        4 => "hash",
        5 => "zset-2",
        9 => "hash-zipmap",
        10 => "list-ziplist",
        11 => "set-intset",
        12 => "zset-ziplist",
        13 => "hash-ziplist",
        14 => "list-quicklist",
        15 => "stream-listpacks",
        16 => "hash-listpack",
        17 => "zset-listpack",
        18 => "list-quicklist-2",
        19 => "stream-listpacks-2",
        20 => "set-listpack",
        21 => "stream-listpacks-3",
        22 => "hash-2",
        23 => "path-hash",
        _ => return Err(format!("Unknown RDB object type {object_type}")),
    })
}
