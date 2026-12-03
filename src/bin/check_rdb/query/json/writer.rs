use std::fmt::{self, Display, Write};
use std::mem::size_of;

use super::super::cell::Budget;

const OVERFLOW: &str = "JSON allocation size overflow";
const ALLOCATION: &str = "Unable to allocate JSON query memory";
const HEX: &[u8; 16] = b"0123456789abcdef";

pub(super) struct Writer<'a> {
    pub(super) output: String,
    pub(super) budget: &'a mut Budget,
}

fn growth(capacity: usize, needed: usize, available: usize) -> Result<usize, String> {
    let ceiling = capacity.checked_add(available).ok_or(OVERFLOW)?;
    if needed > ceiling {
        return Err("Query memory budget exceeded".into());
    }
    Ok(capacity.saturating_mul(2).max(64).max(needed).min(ceiling))
}

impl<'a> Writer<'a> {
    pub(super) fn new(budget: &'a mut Budget) -> Self {
        Self {
            output: String::new(),
            budget,
        }
    }

    pub(super) fn temporary(
        &mut self,
        scope: impl FnOnce(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        let remaining = self.budget.remaining();
        let capacity = self.output.capacity();
        let result = scope(self);
        let charged = remaining
            .checked_sub(self.budget.remaining())
            .ok_or("Invalid JSON temporary memory accounting")?;
        let retained = self.output.capacity().saturating_sub(capacity);
        // Locals have dropped; an allocation error can leave output growth undercharged.
        self.budget.release(charged.saturating_sub(retained))?;
        result
    }

    pub(super) fn reserve(&mut self, additional: usize) -> Result<(), String> {
        let needed = self.output.len().checked_add(additional).ok_or(OVERFLOW)?;
        let capacity = self.output.capacity();
        if needed > capacity {
            let target = growth(capacity, needed, self.budget.remaining())?;
            self.budget.charge(target - capacity)?;
            self.output
                .try_reserve_exact(target - self.output.len())
                .map_err(|_| ALLOCATION)?;
            self.budget
                .charge(self.output.capacity().saturating_sub(target))?;
        }
        Ok(())
    }

    pub(super) fn raw(&mut self, text: &str) -> Result<(), String> {
        self.reserve(text.len())?;
        self.output.push_str(text);
        Ok(())
    }

    pub(super) fn separator(&mut self, index: usize) -> Result<(), String> {
        if index != 0 {
            self.raw(",")?;
        }
        Ok(())
    }

    pub(super) fn leaf(&mut self, bytes: &[u8]) -> Result<(), String> {
        match std::str::from_utf8(bytes) {
            Ok(text) => self.string(text),
            Err(_) => {
                let length = bytes
                    .len()
                    .checked_mul(2)
                    .and_then(|length| length.checked_add(11))
                    .ok_or(OVERFLOW)?;
                self.reserve(length)?;
                self.output.push_str("{\"$hex\":\"");
                for byte in bytes {
                    self.output.push(HEX[(byte >> 4) as usize] as char);
                    self.output.push(HEX[(byte & 15) as usize] as char);
                }
                self.output.push_str("\"}");
                Ok(())
            }
        }
    }

    pub(super) fn string(&mut self, text: &str) -> Result<(), String> {
        let length = text.as_bytes().iter().try_fold(2usize, |length, byte| {
            let width = match byte {
                b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
                0..=31 => 6,
                _ => 1,
            };
            length.checked_add(width).ok_or(OVERFLOW)
        })?;
        self.reserve(length)?;
        self.output.push('"');
        let mut start = 0;
        for (index, byte) in text.bytes().enumerate() {
            let escape = match byte {
                b'"' => "\\\"",
                b'\\' => "\\\\",
                b'\n' => "\\n",
                b'\r' => "\\r",
                b'\t' => "\\t",
                8 => "\\b",
                12 => "\\f",
                0..=31 => "",
                _ => continue,
            };
            self.output.push_str(&text[start..index]);
            if escape.is_empty() {
                self.output.push_str("\\u00");
                self.output.push(HEX[(byte >> 4) as usize] as char);
                self.output.push(HEX[(byte & 15) as usize] as char);
            } else {
                self.output.push_str(escape);
            }
            start = index + 1;
        }
        self.output.push_str(&text[start..]);
        self.output.push('"');
        Ok(())
    }

    pub(super) fn number(&mut self, value: impl Display) -> Result<(), String> {
        let mut buffer = NumberBuffer::new();
        write!(&mut buffer, "{value}").map_err(|_| "JSON number formatting overflow")?;
        self.raw(buffer.as_str())
    }

    pub(super) fn push<T>(&mut self, values: &mut Vec<T>, value: T) -> Result<(), String> {
        self.reserve_item(values)?;
        values.push(value);
        Ok(())
    }

    pub(super) fn reserve_item<T>(&mut self, values: &mut Vec<T>) -> Result<(), String> {
        if values.len() == values.capacity() {
            let size = size_of::<T>();
            if size == 0 {
                return Ok(());
            }
            let capacity = values.capacity();
            let needed = capacity.checked_add(1).ok_or(OVERFLOW)?;
            let target = growth(capacity, needed, self.budget.remaining() / size)?;
            self.budget
                .charge((target - capacity).checked_mul(size).ok_or(OVERFLOW)?)?;
            values
                .try_reserve_exact(target - values.len())
                .map_err(|_| ALLOCATION)?;
            self.budget.charge(
                values
                    .capacity()
                    .saturating_sub(target)
                    .checked_mul(size)
                    .ok_or(OVERFLOW)?,
            )?;
        }
        Ok(())
    }
}

/// Display formatting on the stack avoids hidden integer/float allocations.
pub(super) struct NumberBuffer {
    bytes: [u8; 384],
    length: usize,
}

impl NumberBuffer {
    pub(super) fn new() -> Self {
        Self {
            bytes: [0; 384],
            length: 0,
        }
    }

    pub(super) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.length]).expect("Display emits UTF-8")
    }
}

impl Write for NumberBuffer {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let end = self.length.checked_add(text.len()).ok_or(fmt::Error)?;
        let destination = self.bytes.get_mut(self.length..end).ok_or(fmt::Error)?;
        destination.copy_from_slice(text.as_bytes());
        self.length = end;
        Ok(())
    }
}
