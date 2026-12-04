use crate::record::{RdbRecord, ScanEvent};
use crate::state::RdbState;
use aggregate::Accumulator;
use cell::{retained_payload_bytes, Budget, Cell};
use expr::{Eval, RowSource};
use metadata::{Metadata, MetadataValue};
use plan::{Order, Plan};
use schema::Table;
use std::cmp::Ordering;
use std::collections::{btree_map::Entry, BTreeMap};
use std::mem::size_of;

mod aggregate;
mod cell;
mod content;
mod expr;
mod json;
mod metadata;
mod output;
mod plan;
mod schema;

pub use cell::MEMORY_LIMIT;

pub enum QueryFormat {
    Table,
    Csv,
    Tsv,
}

/// Streaming read-only execution with a conservative retained-data budget.
/// The budget is not a process RSS cap: parser stack and allocator overhead are separate.
pub struct Query {
    plan: Plan,
    rows: Vec<Row>,
    groups: BTreeMap<Vec<Cell>, Group>,
    analysis_time_ms: i64,
    memory_bytes: usize,
    memory_limit: usize,
    failure: Option<String>,
}

pub struct QueryResult {
    headers: Vec<String>,
    rows: Vec<Row>,
}

struct Row {
    values: Vec<Cell>,
    sort: Vec<Cell>,
    ordinal: usize,
}

impl Row {
    fn memory_bytes(&self) -> usize {
        (self.values.capacity() + self.sort.capacity()) * size_of::<Cell>()
            + retained_payload_bytes(self.values.iter().chain(&self.sort))
    }
}

struct Group {
    accumulators: Vec<Accumulator>,
}

impl Group {
    fn memory_bytes(&self, key: &[Cell], key_capacity: usize) -> usize {
        // Includes conservative BTree node slack, edges and container metadata.
        256 + key_capacity * size_of::<Cell>()
            + self.accumulators.capacity() * size_of::<Accumulator>()
            + retained_payload_bytes(
                key.iter()
                    .chain(self.accumulators.iter().map(Accumulator::value)),
            )
    }
}

impl Query {
    #[cfg(test)]
    pub fn parse(sql: &str) -> Result<Self, String> {
        Self::parse_at(sql, crate::state::state_now_ms())
    }

    /// Use the same fixed timestamp when constructing the query and scanning records.
    #[cfg(test)]
    pub fn parse_at(sql: &str, analysis_time_ms: i64) -> Result<Self, String> {
        Self::parse_at_with_memory_limit(sql, analysis_time_ms, MEMORY_LIMIT)
    }

    pub fn parse_at_with_memory_limit(
        sql: &str,
        analysis_time_ms: i64,
        memory_limit: usize,
    ) -> Result<Self, String> {
        let plan = Plan::parse_with_memory_limit(sql, memory_limit)?;
        let memory_bytes = plan.memory_bytes;
        Ok(Self {
            plan,
            rows: Vec::new(),
            groups: BTreeMap::new(),
            analysis_time_ms,
            memory_bytes,
            memory_limit,
            failure: None,
        })
    }

    pub fn push_event(&mut self, event: ScanEvent<'_>) -> Result<(), String> {
        match event {
            ScanEvent::Record(record) => self.push(&record),
            ScanEvent::Aux { key, value } if self.plan.table == Table::Meta => {
                self.push_metadata(Metadata {
                    kind: "aux",
                    key,
                    value: MetadataValue::Bytes(value),
                })
            }
            ScanEvent::Aux { .. } => Ok(()),
        }
    }

    /// Submit file summary properties after a complete successful scan.
    pub fn complete_scan(&mut self, state: &RdbState, physical_bytes: u64) -> Result<(), String> {
        if self.plan.table != Table::Meta {
            return Ok(());
        }
        for metadata in metadata::summary(state, physical_bytes) {
            self.push_metadata(metadata)?;
        }
        Ok(())
    }

    fn push_metadata(&mut self, metadata: Metadata<'_>) -> Result<(), String> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = self.push_row(RowSource::Meta(metadata));
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }

    pub fn push(&mut self, record: &RdbRecord<'_>) -> Result<(), String> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = if record.analysis_time_ms != self.analysis_time_ms {
            Err(
                "Record analysis timestamp differs from the fixed query timestamp; use parse_at"
                    .into(),
            )
        } else if self.plan.table == Table::Data {
            self.push_row(RowSource::Data(record))
        } else {
            Ok(())
        };
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }

    fn push_row(&mut self, source: RowSource<'_, '_>) -> Result<(), String> {
        let mut eval = Eval {
            source,
            groups: &[],
            aggregates: &[],
            analysis_time_ms: self.analysis_time_ms,
            budget: Budget::new(self.memory_limit.saturating_sub(self.memory_bytes)),
            value_length: None,
            value_json: None,
        };
        if let Some(node) = &self.plan.selection {
            if eval.eval(node)?.truth()? != Some(true) {
                return Ok(());
            }
        }
        if !self.plan.is_grouped {
            let row = evaluate_row(&self.plan, &mut eval)?;
            drop(eval);
            return self.store_row(row);
        }
        eval.budget
            .charge(self.plan.groups.len() * size_of::<Cell>())?;
        let key = self
            .plan
            .groups
            .iter()
            .map(|node| eval.eval(node))
            .collect::<Result<Vec<_>, _>>()?;
        eval.budget
            .charge(self.plan.aggregates.len() * size_of::<Cell>())?;
        let values = self
            .plan
            .aggregates
            .iter()
            .map(|spec| {
                spec.argument
                    .as_ref()
                    .map_or(Ok(Cell::Int(1)), |node| eval.eval(node))
            })
            .collect::<Result<Vec<_>, _>>()?;
        match self.groups.entry(key) {
            Entry::Occupied(mut entry) => {
                let old = entry
                    .get()
                    .memory_bytes(entry.key(), entry.key().capacity());
                for ((state, spec), value) in entry
                    .get_mut()
                    .accumulators
                    .iter_mut()
                    .zip(&self.plan.aggregates)
                    .zip(values)
                {
                    state.push(spec.kind, value)?;
                }
                let new = entry
                    .get()
                    .memory_bytes(entry.key(), entry.key().capacity());
                self.memory_bytes = self.memory_bytes - old + new;
                check_memory(self.memory_bytes, self.memory_limit)?;
            }
            Entry::Vacant(entry) => {
                eval.budget
                    .charge(256 + self.plan.aggregates.len() * size_of::<Accumulator>())?;
                let mut group = Group {
                    accumulators: (0..self.plan.aggregates.len())
                        .map(|_| Accumulator::new())
                        .collect(),
                };
                for ((state, spec), value) in group
                    .accumulators
                    .iter_mut()
                    .zip(&self.plan.aggregates)
                    .zip(values)
                {
                    state.push(spec.kind, value)?;
                }
                let bytes = group.memory_bytes(entry.key(), entry.key().capacity());
                check_memory(self.memory_bytes + bytes, self.memory_limit)?;
                self.memory_bytes += bytes;
                entry.insert(group);
            }
        }
        Ok(())
    }

    fn store_row(&mut self, mut row: Row) -> Result<(), String> {
        // Later records are still evaluated; retain only the unordered result prefix.
        if !self.plan.is_grouped
            && self.plan.order.is_empty()
            && self
                .plan
                .limit
                .is_some_and(|limit| self.rows.len() >= limit)
        {
            return Ok(());
        }
        let row_bytes = row.memory_bytes();
        if self.rows.len() == self.rows.capacity() {
            let capacity = self
                .rows
                .capacity()
                .max(4)
                .checked_mul(2)
                .ok_or("Query memory budget exceeded")?;
            let extra = (capacity - self.rows.capacity()) * size_of::<Row>();
            check_memory(self.memory_bytes + extra + row_bytes, self.memory_limit)?;
            let old = self.rows.capacity();
            self.rows
                .try_reserve_exact(capacity - self.rows.len())
                .map_err(|_| "Cannot allocate query result rows")?;
            self.memory_bytes += (self.rows.capacity() - old) * size_of::<Row>();
        }
        check_memory(self.memory_bytes + row_bytes, self.memory_limit)?;
        self.memory_bytes += row_bytes;
        row.ordinal = self.rows.len();
        self.rows.push(row);
        Ok(())
    }

    pub fn finish(mut self) -> Result<QueryResult, String> {
        if let Some(error) = self.failure {
            return Err(error);
        }
        if self.plan.is_grouped {
            if self.plan.groups.is_empty() && self.groups.is_empty() {
                let group = Group {
                    accumulators: (0..self.plan.aggregates.len())
                        .map(|_| Accumulator::new())
                        .collect(),
                };
                self.memory_bytes += group.memory_bytes(&[], 0);
                self.groups.insert(Vec::new(), group);
            }
            while let Some((key, group)) = self.groups.pop_first() {
                let bytes = group.memory_bytes(&key, key.capacity());
                let aggregate_bytes = group.accumulators.len() * size_of::<Cell>();
                check_memory(self.memory_bytes + aggregate_bytes, self.memory_limit)?;
                let aggregates = group
                    .accumulators
                    .into_iter()
                    .zip(&self.plan.aggregates)
                    .map(|(state, spec)| state.finish(spec.kind))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut eval = Eval {
                    source: RowSource::Group,
                    groups: &key,
                    aggregates: &aggregates,
                    analysis_time_ms: self.analysis_time_ms,
                    budget: Budget::new(
                        self.memory_limit
                            .saturating_sub(self.memory_bytes + aggregate_bytes),
                    ),
                    value_length: None,
                    value_json: None,
                };
                let should_output = self.plan.having.as_ref().map_or(Ok(true), |node| {
                    Ok::<_, String>(eval.eval(node)?.truth()? == Some(true))
                })?;
                let row = if should_output {
                    Some(evaluate_row(&self.plan, &mut eval)?)
                } else {
                    None
                };
                // Release unretained JSON before reclaiming the group budget.
                drop(eval);
                drop(aggregates);
                drop(key);
                self.memory_bytes -= bytes;
                if let Some(row) = row {
                    self.store_row(row)?;
                }
            }
        }
        validate_sort_types(&self.rows, &self.plan.order)?;
        // An explicit ordinal preserves input/group-key ties without sort scratch space.
        if !self.plan.order.is_empty() {
            self.rows.sort_unstable_by(|a, b| {
                compare_rows(a, b, &self.plan.order).then_with(|| a.ordinal.cmp(&b.ordinal))
            });
        }
        let mut rows = self.rows;
        if let Some(limit) = self.plan.limit {
            rows.truncate(limit);
        }
        for row in &mut rows {
            row.sort = Vec::new();
        }
        Ok(QueryResult {
            headers: self.plan.headers,
            rows,
        })
    }
}

fn evaluate_row(plan: &Plan, eval: &mut Eval<'_, '_>) -> Result<Row, String> {
    eval.budget
        .charge((plan.projection.len() + plan.order.len()) * size_of::<Cell>())?;
    let values = plan
        .projection
        .iter()
        .map(|node| eval.eval(node))
        .collect::<Result<Vec<_>, _>>()?;
    let sort = plan
        .order
        .iter()
        .map(|order| eval.eval(&order.node))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Row {
        values,
        sort,
        ordinal: 0,
    })
}

fn check_memory(bytes: usize, memory_limit: usize) -> Result<(), String> {
    if bytes > memory_limit {
        return Err(format!(
            "Query memory budget exceeded (limit: {memory_limit} bytes)"
        ));
    }
    Ok(())
}

fn validate_sort_types(rows: &[Row], order: &[Order]) -> Result<(), String> {
    for index in 0..order.len() {
        let mut first: Option<&Cell> = None;
        for row in rows {
            let value = &row.sort[index];
            if value.is_null() {
                continue;
            }
            if let Some(first) = first {
                first.compare(value)?;
            } else {
                first = Some(value);
            }
        }
    }
    Ok(())
}

fn compare_rows(a: &Row, b: &Row, order: &[Order]) -> Ordering {
    for ((a, b), order) in a.sort.iter().zip(&b.sort).zip(order) {
        let comparison = match (a.is_null(), b.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if order.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if order.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                if order.is_descending {
                    b.cmp(a)
                } else {
                    a.cmp(b)
                }
            }
        };
        if comparison != Ordering::Equal {
            return comparison;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests;
