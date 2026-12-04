use super::cell::{arithmetic, Cell};
use super::expr::Node;
use sqlparser::ast::BinaryOperator;
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AggregateKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

pub(super) struct AggregateSpec {
    pub kind: AggregateKind,
    pub argument: Option<Node>,
}

pub(super) struct Accumulator {
    value: Cell,
    count: i64,
}

impl Accumulator {
    pub fn new() -> Self {
        Self {
            value: Cell::Null,
            count: 0,
        }
    }

    pub fn value(&self) -> &Cell {
        &self.value
    }

    pub fn push(&mut self, kind: AggregateKind, value: Cell) -> Result<(), String> {
        if value.is_null() {
            return Ok(());
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or("Aggregate count overflow")?;
        match kind {
            AggregateKind::Count => {}
            AggregateKind::Sum => {
                value.number()?;
                self.value = if self.value.is_null() {
                    value
                } else {
                    arithmetic(&BinaryOperator::Plus, self.value.clone(), value)?
                };
            }
            AggregateKind::Avg => {
                let sum = if self.value.is_null() {
                    0.0
                } else {
                    self.value.number()?
                };
                self.value = Cell::float(sum + value.number()?)?;
            }
            AggregateKind::Min | AggregateKind::Max => {
                if self.value.is_null()
                    || self.value.compare(&value)?
                        == if kind == AggregateKind::Min {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                {
                    self.value = value;
                }
            }
        }
        Ok(())
    }

    pub fn finish(self, kind: AggregateKind) -> Result<Cell, String> {
        match kind {
            AggregateKind::Count => Ok(Cell::Int(self.count)),
            AggregateKind::Avg if self.count != 0 => {
                Cell::float(self.value.number()? / self.count as f64)
            }
            _ => Ok(self.value),
        }
    }
}
