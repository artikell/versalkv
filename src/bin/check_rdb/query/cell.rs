use sqlparser::ast::BinaryOperator as Op;
use std::cmp::Ordering;
use std::sync::Arc;

pub(super) const MEMORY_LIMIT: usize = 64 * 1024 * 1024;
pub(super) const JSON_OVERHEAD: usize = 64;

#[derive(Debug, Clone)]
pub(super) enum Cell {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Json(Arc<String>),
    Bytes(Vec<u8>),
    // Metadata text retains arbitrary bytes while comparing to ordinary SQL text.
    BinaryText(Vec<u8>),
}

impl Cell {
    pub fn integer(value: u64) -> Result<Self, String> {
        i64::try_from(value)
            .map(Self::Int)
            .map_err(|_| "Integer overflow".into())
    }

    pub fn float(value: f64) -> Result<Self, String> {
        if value.is_finite() {
            Ok(Self::Float(value))
        } else {
            Err("Non-finite floating point result".into())
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn truth(&self) -> Result<Option<bool>, String> {
        match self {
            Self::Null => Ok(None),
            Self::Int(value) => Ok(Some(*value != 0)),
            Self::Float(value) => Ok(Some(*value != 0.0)),
            _ => Err("Boolean expression requires a number or NULL".into()),
        }
    }

    pub fn boolean(value: Option<bool>) -> Self {
        value.map_or(Self::Null, |value| Self::Int(i64::from(value)))
    }

    pub fn number(&self) -> Result<f64, String> {
        match self {
            Self::Int(value) => Ok(*value as f64),
            Self::Float(value) => Ok(*value),
            _ => Err("Numeric expression requires a number".into()),
        }
    }

    pub fn int(&self) -> Result<i64, String> {
        match self {
            Self::Int(value) => Ok(*value),
            _ => Err("Expected an integer argument".into()),
        }
    }

    pub fn text(&self) -> Result<&str, String> {
        match self {
            Self::Text(value) => Ok(value),
            Self::Json(value) => Ok(value),
            Self::Bytes(value) | Self::BinaryText(value) => {
                std::str::from_utf8(value).map_err(|_| "Text operation requires valid UTF-8".into())
            }
            _ => Err("Expected text or UTF-8 bytes".into()),
        }
    }

    pub fn payload_bytes(&self) -> usize {
        match self {
            Self::Text(value) => value.capacity(),
            Self::Json(value) => value.capacity() + JSON_OVERHEAD,
            Self::Bytes(value) | Self::BinaryText(value) => value.capacity(),
            _ => 0,
        }
    }

    pub fn unshared_payload_bytes(&self) -> usize {
        if matches!(self, Self::Json(_)) {
            0
        } else {
            self.payload_bytes()
        }
    }

    pub fn comparable(&self, other: &Self) -> bool {
        self.is_null() || other.is_null() || self.kind() == other.kind()
    }

    fn kind(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Int(_) | Self::Float(_) => 1,
            Self::Text(_) | Self::Json(_) | Self::BinaryText(_) => 2,
            Self::Bytes(_) => 3,
        }
    }

    pub fn compare(&self, other: &Self) -> Result<Ordering, String> {
        if !self.comparable(other) {
            return Err("Cannot compare or sort different value types; use CAST".into());
        }
        Ok(self.cmp(other))
    }

    pub fn display(&self) -> String {
        match self {
            Self::Null => String::new(),
            Self::Int(value) => value.to_string(),
            Self::Float(value) => value.to_string(),
            Self::Text(value) => value.clone(),
            Self::Json(value) => value.as_ref().clone(),
            Self::Bytes(value) => hex::encode(value),
            Self::BinaryText(value) => match std::str::from_utf8(value) {
                Ok(text) => text.to_owned(),
                Err(_) => format!("{{\"$hex\":\"{}\"}}", hex::encode(value)),
            },
        }
    }
}

// Compare integers to floats without losing integer precision above 2^53.
fn compare_int_float(integer: i64, float: f64) -> Ordering {
    if float >= 9223372036854775808.0 {
        return Ordering::Less;
    }
    if float < -9223372036854775808.0 {
        return Ordering::Greater;
    }
    integer.cmp(&(float as i64)).then_with(|| {
        if float.fract() > 0.0 {
            Ordering::Less
        } else if float.fract() < 0.0 {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    })
}

impl Ord for Cell {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (Self::Int(a), Self::Float(b)) => compare_int_float(*a, *b),
            (Self::Float(a), Self::Int(b)) => compare_int_float(*b, *a).reverse(),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Json(a), Self::Json(b)) => a.cmp(b),
            (Self::Text(a), Self::Json(b)) => a.as_str().cmp(b.as_str()),
            (Self::Json(a), Self::Text(b)) => a.as_str().cmp(b.as_str()),
            (Self::BinaryText(a), Self::BinaryText(b)) => a.cmp(b),
            (Self::BinaryText(a), Self::Text(b)) => a.as_slice().cmp(b.as_bytes()),
            (Self::Text(a), Self::BinaryText(b)) => a.as_bytes().cmp(b.as_slice()),
            (Self::BinaryText(a), Self::Json(b)) => a.as_slice().cmp(b.as_bytes()),
            (Self::Json(a), Self::BinaryText(b)) => a.as_bytes().cmp(b.as_slice()),
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            _ => self.kind().cmp(&other.kind()),
        }
    }
}

impl PartialOrd for Cell {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Cell {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Cell {}

/// Count a shared JSON allocation once within its owning row or group.
pub(super) fn retained_payload_bytes<'a>(cells: impl Iterator<Item = &'a Cell> + Clone) -> usize {
    let mut total = 0;
    for (index, cell) in cells.clone().enumerate() {
        if let Cell::Json(value) = cell {
            if cells
                .clone()
                .take(index)
                .any(|previous| matches!(previous, Cell::Json(other) if Arc::ptr_eq(value, other)))
            {
                continue;
            }
        }
        total += cell.payload_bytes();
    }
    total
}

pub(super) fn arithmetic(op: &Op, left: Cell, right: Cell) -> Result<Cell, String> {
    if left.is_null() || right.is_null() {
        return Ok(Cell::Null);
    }
    if let (Cell::Int(a), Cell::Int(b)) = (&left, &right) {
        if matches!(op, Op::Divide | Op::Modulo) && *b == 0 {
            return Err("Division by zero".into());
        }
        let value = match op {
            Op::Plus => a.checked_add(*b),
            Op::Minus => a.checked_sub(*b),
            Op::Multiply => a.checked_mul(*b),
            Op::Divide => a.checked_div(*b),
            Op::Modulo => a.checked_rem(*b),
            _ => return Err("Unsupported arithmetic operator".into()),
        };
        return value
            .map(Cell::Int)
            .ok_or_else(|| "Integer overflow".into());
    }
    let a = left.number()?;
    let b = right.number()?;
    if matches!(op, Op::Divide | Op::Modulo) && b == 0.0 {
        return Err("Division by zero".into());
    }
    Cell::float(match op {
        Op::Plus => a + b,
        Op::Minus => a - b,
        Op::Multiply => a * b,
        Op::Divide => a / b,
        Op::Modulo => a % b,
        _ => return Err("Unsupported arithmetic operator".into()),
    })
}

pub(super) struct Budget {
    used: usize,
    limit: usize,
}

impl Budget {
    pub fn new(limit: usize) -> Self {
        Self { used: 0, limit }
    }

    pub fn charge(&mut self, bytes: usize) -> Result<(), String> {
        let used = self
            .used
            .checked_add(bytes)
            .ok_or("Query memory budget exceeded")?;
        if used > self.limit {
            return Err("Query memory budget exceeded (64 MiB)".into());
        }
        self.used = used;
        Ok(())
    }

    pub fn copy(&mut self, value: &Cell) -> Result<Cell, String> {
        // JSON clones share an already charged allocation.
        self.charge(value.unshared_payload_bytes())?;
        Ok(value.clone())
    }

    pub fn remaining(&self) -> usize {
        self.limit - self.used
    }

    pub fn release(&mut self, bytes: usize) -> Result<(), String> {
        self.used = self
            .used
            .checked_sub(bytes)
            .ok_or("Invalid query memory budget release")?;
        Ok(())
    }

    pub fn text(&mut self, value: &str) -> Result<Cell, String> {
        self.charge(value.len())?;
        Ok(Cell::Text(value.into()))
    }

    pub fn bytes(&mut self, value: &[u8]) -> Result<Cell, String> {
        self.charge(value.len())?;
        Ok(Cell::Bytes(value.into()))
    }

    pub fn binary_text(&mut self, value: &[u8]) -> Result<Cell, String> {
        self.charge(value.len())?;
        Ok(Cell::BinaryText(value.into()))
    }
}
