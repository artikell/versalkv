use super::cell::Cell;
use super::{QueryFormat, QueryResult};
use std::io::{self, Write};

impl QueryResult {
    pub fn write(&self, format: QueryFormat, writer: &mut dyn Write) -> io::Result<()> {
        match format {
            QueryFormat::Table => self.write_table(writer),
            QueryFormat::Csv => self.write_delimited(writer, true),
            QueryFormat::Tsv => self.write_delimited(writer, false),
        }
    }

    fn write_delimited(&self, writer: &mut dyn Write, is_csv: bool) -> io::Result<()> {
        write_fields(writer, &self.headers, is_csv)?;
        for row in &self.rows {
            for (index, value) in row.values.iter().enumerate() {
                if index != 0 {
                    writer.write_all(if is_csv { b"," } else { b"\t" })?;
                }
                write_cell(writer, value, Some(is_csv))?;
            }
            writer.write_all(if is_csv { b"\r\n" } else { b"\n" })?;
        }
        Ok(())
    }

    fn write_table(&self, writer: &mut dyn Write) -> io::Result<()> {
        let mut widths: Vec<_> = self
            .headers
            .iter()
            .map(|header| escaped_width(header))
            .collect();
        for row in &self.rows {
            for (width, cell) in widths.iter_mut().zip(&row.values) {
                *width = (*width).max(cell_width(cell));
            }
        }
        for (index, (header, width)) in self.headers.iter().zip(&widths).enumerate() {
            if index > 0 {
                writer.write_all(b" | ")?;
            }
            write_escaped(writer, header)?;
            write_padding(writer, *width - escaped_width(header), b' ')?;
        }
        writer.write_all(b"\n")?;
        for (index, width) in widths.iter().enumerate() {
            if index > 0 {
                writer.write_all(b"-+-")?;
            }
            write_padding(writer, *width, b'-')?;
        }
        writer.write_all(b"\n")?;
        for row in &self.rows {
            for (index, (cell, width)) in row.values.iter().zip(&widths).enumerate() {
                if index > 0 {
                    writer.write_all(b" | ")?;
                }
                write_cell(writer, cell, None)?;
                write_padding(writer, *width - cell_width(cell), b' ')?;
            }
            writer.write_all(b"\n")?;
        }
        Ok(())
    }
}

fn cell_width(cell: &Cell) -> usize {
    match cell {
        Cell::Null => 0,
        Cell::Bytes(value) => value.len() * 2,
        Cell::Text(value) => escaped_width(value),
        Cell::Json(value) => escaped_width(value),
        Cell::BinaryText(value) => match std::str::from_utf8(value) {
            Ok(text) => escaped_width(text),
            Err(_) => value.len() * 2 + 11,
        },
        _ => cell.display().len(),
    }
}

fn write_cell(writer: &mut dyn Write, cell: &Cell, delimited: Option<bool>) -> io::Result<()> {
    match cell {
        Cell::Null => Ok(()),
        Cell::Bytes(value) => write_hex(writer, value),
        Cell::BinaryText(value) => match std::str::from_utf8(value) {
            Ok(text) => match delimited {
                Some(is_csv) => write_field(writer, text, is_csv),
                None => write_escaped(writer, text),
            },
            Err(_) => {
                writer.write_all(if delimited == Some(true) {
                    b"\"{\"\"$hex\"\":\"\""
                } else {
                    b"{\"$hex\":\""
                })?;
                write_hex(writer, value)?;
                writer.write_all(if delimited == Some(true) {
                    b"\"\"}\""
                } else {
                    b"\"}"
                })
            }
        },
        Cell::Text(value) => match delimited {
            Some(is_csv) => write_field(writer, value, is_csv),
            None => write_escaped(writer, value),
        },
        Cell::Json(value) => match delimited {
            Some(is_csv) => write_field(writer, value, is_csv),
            None => write_escaped(writer, value),
        },
        _ => writer.write_all(cell.display().as_bytes()),
    }
}

fn write_hex(writer: &mut dyn Write, value: &[u8]) -> io::Result<()> {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = [0; 1024];
    for chunk in value.chunks(output.len() / 2) {
        for (index, byte) in chunk.iter().enumerate() {
            output[index * 2] = DIGITS[(byte >> 4) as usize];
            output[index * 2 + 1] = DIGITS[(byte & 15) as usize];
        }
        writer.write_all(&output[..chunk.len() * 2])?;
    }
    Ok(())
}
fn write_fields(writer: &mut dyn Write, fields: &[String], is_csv: bool) -> io::Result<()> {
    for (index, field) in fields.iter().enumerate() {
        if index > 0 {
            writer.write_all(if is_csv { b"," } else { b"\t" })?;
        }
        write_field(writer, field, is_csv)?;
    }
    writer.write_all(if is_csv { b"\r\n" } else { b"\n" })
}

fn write_field(writer: &mut dyn Write, field: &str, is_csv: bool) -> io::Result<()> {
    if !is_csv {
        return write_escaped(writer, field);
    }
    if !field
        .bytes()
        .any(|byte| matches!(byte, b',' | b'"' | b'\r' | b'\n'))
    {
        return write_text_chunks(writer, field);
    }
    writer.write_all(b"\"")?;
    for (index, part) in field.split('"').enumerate() {
        if index > 0 {
            writer.write_all(b"\"\"")?;
        }
        write_text_chunks(writer, part)?;
    }
    writer.write_all(b"\"")
}

fn write_text_chunks(writer: &mut dyn Write, text: &str) -> io::Result<()> {
    for chunk in text.as_bytes().chunks(1024) {
        writer.write_all(chunk)?;
    }
    Ok(())
}

fn escaped_width(text: &str) -> usize {
    text.chars()
        .map(|character| match character {
            '\\' | '\t' | '\r' | '\n' | '\0' => 2,
            character if character.is_control() => {
                if (character as u32) <= 0xff {
                    4
                } else {
                    4 + format!("{:x}", character as u32).len()
                }
            }
            // Prevent Unicode line separators and bidi controls from changing terminal layout.
            '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' => 8,
            _ => 1,
        })
        .sum()
}

fn write_escaped(writer: &mut dyn Write, text: &str) -> io::Result<()> {
    for character in text.chars() {
        match character {
            '\\' => writer.write_all(b"\\\\")?,
            '\t' => writer.write_all(b"\\t")?,
            '\r' => writer.write_all(b"\\r")?,
            '\n' => writer.write_all(b"\\n")?,
            '\0' => writer.write_all(b"\\0")?,
            character if character.is_control() && (character as u32) <= 0xff => {
                write!(writer, "\\x{:02x}", character as u32)?;
            }
            character
                if character.is_control()
                    || matches!(character, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
            {
                write!(writer, "\\u{{{:x}}}", character as u32)?;
            }
            character => {
                let mut encoded = [0; 4];
                writer.write_all(character.encode_utf8(&mut encoded).as_bytes())?;
            }
        }
    }
    Ok(())
}

fn write_padding(writer: &mut dyn Write, count: usize, byte: u8) -> io::Result<()> {
    let block = [byte; 256];
    let mut remaining = count;
    while remaining > 0 {
        let length = remaining.min(block.len());
        writer.write_all(&block[..length])?;
        remaining -= length;
    }
    Ok(())
}
