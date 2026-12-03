use super::aggregate::{AggregateKind, AggregateSpec};
use super::cell::Cell;
#[cfg(test)]
use super::cell::MEMORY_LIMIT;
use super::expr::{Function as Scalar, Measure, Node};
use super::schema::Table;
use sqlparser::ast::*;
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::BTreeMap;
use std::mem::size_of;

const MAX_NODES: usize = 4096;
const MAX_DEPTH: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Names {
    Columns,
    Aliases,
    Groups,
}

pub(super) struct Order {
    pub node: Node,
    pub is_descending: bool,
    pub nulls_first: bool,
}

pub(super) struct Plan {
    pub table: Table,
    pub memory_bytes: usize,
    pub headers: Vec<String>,
    pub projection: Vec<Node>,
    pub selection: Option<Node>,
    pub groups: Vec<Node>,
    pub having: Option<Node>,
    pub order: Vec<Order>,
    pub limit: Option<usize>,
    pub aggregates: Vec<AggregateSpec>,
    pub is_grouped: bool,
}

impl Plan {
    #[cfg(test)]
    pub fn parse(sql: &str) -> Result<Self, String> {
        Self::parse_with_memory_limit(sql, MEMORY_LIMIT)
    }

    pub fn parse_with_memory_limit(sql: &str, memory_limit: usize) -> Result<Self, String> {
        if sql.len() > 64 * 1024 {
            return Err("SQL input exceeds the 64 KiB limit".into());
        }
        // sqlparser's bounded recursion still needs more stack than a native test thread.
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name("rdb-sql-parser".into())
                .stack_size(16 * 1024 * 1024)
                .spawn_scoped(scope, || Self::parse_inner(sql, memory_limit))
                .map_err(|error| format!("Cannot start SQL parser: {error}"))?
                .join()
                .map_err(|_| "SQL parser thread failed".to_string())?
        })
    }

    fn parse_inner(sql: &str, memory_limit: usize) -> Result<Self, String> {
        let tokens = Tokenizer::new(&GenericDialect {}, sql)
            .tokenize_with_location()
            .map_err(|error| error.to_string())?;
        let mut previous_limit = false;
        for token in &tokens {
            if matches!(token.token, Token::Whitespace(_)) {
                continue;
            }
            if previous_limit
                && matches!(&token.token, Token::Word(word) if word.keyword == Keyword::ALL && word.quote_style.is_none())
            {
                return Err(
                    "LIMIT ALL is not supported; use a non-negative integer literal".into(),
                );
            }
            previous_limit = matches!(&token.token, Token::Word(word) if word.keyword == Keyword::LIMIT && word.quote_style.is_none());
        }
        let statements = Parser::new(&GenericDialect {})
            .with_recursion_limit(MAX_DEPTH)
            .with_tokens_with_locations(tokens)
            .parse_statements()
            .map_err(|error| error.to_string())?;
        if statements.len() != 1 {
            return Err("Exactly one SELECT statement is required".into());
        }
        let Statement::Query(query) = &statements[0] else {
            return Err("Only read-only SELECT statements are supported".into());
        };
        validate_query(query)?;
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Err("Set operations and subqueries are not supported".into());
        };
        validate_select(select)?;
        let (table, qualifier) = validate_table(select)?;
        let mut compiler = Compiler {
            table,
            qualifier,
            aliases: BTreeMap::new(),
            aggregates: Vec::new(),
            nodes: 0,
            memory_bytes: 0,
            memory_limit,
        };
        let selection = select
            .selection
            .as_ref()
            .map(|expr| compiler.expr(expr, 1, false, Names::Columns))
            .transpose()?;
        let mut headers = Vec::new();
        let mut projection = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                    let node = compiler.expr(expr, 1, true, Names::Columns)?;
                    let header = match item {
                        SelectItem::ExprWithAlias { alias, .. } => {
                            let name = ident_name(alias);
                            compiler.charge_copy(&node)?;
                            compiler.charge_bytes(256 + name.len())?;
                            if compiler
                                .aliases
                                .insert(name.clone(), node.clone())
                                .is_some()
                            {
                                return Err(format!("Duplicate projection alias {name}"));
                            }
                            alias.value.clone()
                        }
                        _ => expr.to_string(),
                    };
                    compiler.charge_bytes(header.len() + size_of::<String>())?;
                    headers.push(header);
                    projection.push(node);
                }
                SelectItem::Wildcard(options) => {
                    validate_wildcard(options)?;
                    compiler.wildcard(&mut projection, &mut headers)?;
                }
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) => {
                    validate_wildcard(options)?;
                    if object_name(name)? != compiler.qualifier {
                        return Err("Unknown wildcard table qualifier".into());
                    }
                    compiler.wildcard(&mut projection, &mut headers)?;
                }
                _ => return Err("Unsupported projection syntax".into()),
            }
        }
        if projection.is_empty() {
            return Err("At least one projection is required".into());
        }
        let groups = match &select.group_by {
            GroupByExpr::Expressions(exprs, modifiers) if modifiers.is_empty() => exprs
                .iter()
                .map(|expr| compiler.clause_expr(expr, &projection, Names::Groups))
                .collect::<Result<Vec<_>, _>>()?,
            _ => return Err("Unsupported GROUP BY modifier".into()),
        };
        let mut having = select
            .having
            .as_ref()
            .map(|expr| compiler.expr(expr, 1, true, Names::Aliases))
            .transpose()?;
        let mut order = Vec::new();
        if let Some(order_by) = &query.order_by {
            if order_by.interpolate.is_some() {
                return Err("ORDER BY INTERPOLATE is not supported".into());
            }
            let OrderByKind::Expressions(exprs) = &order_by.kind else {
                return Err("ORDER BY ALL is not supported".into());
            };
            for expr in exprs {
                if expr.with_fill.is_some() {
                    return Err("ORDER BY WITH FILL is not supported".into());
                }
                let is_descending = match expr.options.sort {
                    None | Some(OrderBySort::Asc) => false,
                    Some(OrderBySort::Desc) => true,
                    Some(OrderBySort::Using(_)) => {
                        return Err("ORDER BY USING is not supported".into())
                    }
                };
                order.push(Order {
                    node: compiler.clause_expr(&expr.expr, &projection, Names::Aliases)?,
                    is_descending,
                    // PostgreSQL defaults: NULLS LAST for ASC, FIRST for DESC.
                    nulls_first: expr.options.nulls_first.unwrap_or(is_descending),
                });
            }
        }
        let is_grouped = !groups.is_empty() || !compiler.aggregates.is_empty() || having.is_some();
        if is_grouped {
            for node in &mut projection {
                node.cover_groups(&groups)?;
            }
            if let Some(node) = &mut having {
                node.cover_groups(&groups)?;
            }
            for order in &mut order {
                order.node.cover_groups(&groups)?;
            }
        }
        let limit = match &query.limit_clause {
            None => None,
            Some(LimitClause::LimitOffset {
                limit: Some(Expr::Value(value)),
                offset: None,
                limit_by,
            }) if limit_by.is_empty() => match &value.value {
                Value::Number(number, false)
                    if number.bytes().all(|byte| byte.is_ascii_digit()) =>
                {
                    Some(number.parse().map_err(|_| "LIMIT integer is too large")?)
                }
                _ => return Err("LIMIT requires a non-negative integer literal".into()),
            },
            _ => return Err("Only LIMIT with a non-negative integer literal is supported".into()),
        };
        Ok(Self {
            table,
            memory_bytes: compiler.memory_bytes,
            headers,
            projection,
            selection,
            groups,
            having,
            order,
            limit,
            aggregates: compiler.aggregates,
            is_grouped,
        })
    }
}

struct Compiler {
    table: Table,
    qualifier: String,
    aliases: BTreeMap<String, Node>,
    aggregates: Vec<AggregateSpec>,
    nodes: usize,
    memory_bytes: usize,
    memory_limit: usize,
}

impl Compiler {
    fn charge(&mut self, count: usize) -> Result<(), String> {
        self.nodes += count;
        if self.nodes > MAX_NODES {
            return Err("Query plan exceeds the 4096 expression node limit".into());
        }
        // Covers nodes plus conservative collection capacity and wrapper slack.
        self.charge_bytes(count * size_of::<Node>() * 2)
    }

    fn charge_bytes(&mut self, bytes: usize) -> Result<(), String> {
        self.memory_bytes = self
            .memory_bytes
            .checked_add(bytes)
            .ok_or("Query plan memory budget exceeded")?;
        if self.memory_bytes > self.memory_limit {
            return Err(format!(
                "Query plan memory budget exceeded (limit: {} bytes)",
                self.memory_limit
            ));
        }
        Ok(())
    }

    fn charge_copy(&mut self, node: &Node) -> Result<(), String> {
        let (count, _, _, bytes) = measure(node);
        self.charge(count)?;
        self.charge_bytes(bytes)
    }

    fn clause_expr(
        &mut self,
        expr: &Expr,
        projection: &[Node],
        names: Names,
    ) -> Result<Node, String> {
        let allow_aggregate = names != Names::Groups;
        let clause = if allow_aggregate {
            "ORDER BY"
        } else {
            "GROUP BY"
        };
        match expr {
            Expr::Nested(expr) => self.clause_expr(expr, projection, names),
            Expr::Value(value) => {
                if let Value::Number(number, false) = &value.value {
                    if number.bytes().all(|byte| byte.is_ascii_digit()) {
                        let index = number
                            .parse::<usize>()
                            .map_err(|_| format!("{clause} projection position is too large"))?;
                        let node = index
                            .checked_sub(1)
                            .and_then(|index| projection.get(index))
                            .ok_or_else(|| {
                                format!("{clause} projection position is out of range")
                            })?;
                        if !allow_aggregate && measure(node).2 {
                            return Err("Aggregate expressions are not allowed in GROUP BY".into());
                        }
                        self.charge_copy(node)?;
                        return Ok(node.clone());
                    }
                }
                self.expr(expr, 1, allow_aggregate, names)
            }
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } if matches!(expr.as_ref(), Expr::Value(value) if matches!(value.value, Value::Number(_, false))) => {
                Err(format!("{clause} projection position must be positive"))
            }
            _ => self.expr(expr, 1, allow_aggregate, names),
        }
    }

    fn wildcard(
        &mut self,
        projection: &mut Vec<Node>,
        headers: &mut Vec<String>,
    ) -> Result<(), String> {
        self.charge(self.table.columns().len())?;
        for (index, name) in self.table.columns().iter().enumerate() {
            projection.push(Node::Column(self.table.column_index(index)));
            self.charge_bytes(name.len() + size_of::<String>())?;
            headers.push((*name).into());
        }
        Ok(())
    }

    fn expr(
        &mut self,
        expr: &Expr,
        depth: usize,
        allow_aggregate: bool,
        names: Names,
    ) -> Result<Node, String> {
        if depth > MAX_DEPTH {
            return Err("Query expression exceeds the depth limit of 64".into());
        }
        self.charge(1)?;
        match expr {
            Expr::Identifier(ident) => {
                let name = ident_name(ident);
                let column = self
                    .table
                    .columns()
                    .iter()
                    .position(|column| *column == name)
                    .map(|index| self.table.column_index(index));
                let measurement = Measure::from_name(&name)
                    .filter(|measure| self.table == Table::Data && measure.argument_count() == 0);
                if names == Names::Groups {
                    if let Some(index) = column {
                        return Ok(Node::Column(index));
                    }
                    if let Some(measurement) = measurement {
                        return Ok(Node::Call(Scalar::Measure(measurement), Vec::new()));
                    }
                }
                if names != Names::Columns {
                    if let Some((count, height, has_aggregate, bytes)) =
                        self.aliases.get(&name).map(measure)
                    {
                        if depth + height - 1 > MAX_DEPTH {
                            return Err("Expanded alias exceeds the expression depth limit".into());
                        }
                        if has_aggregate && !allow_aggregate {
                            return Err("Aggregate expressions are not allowed here".into());
                        }
                        self.charge(count)?;
                        self.charge_bytes(bytes)?;
                        return self
                            .aliases
                            .get(&name)
                            .cloned()
                            .ok_or_else(|| format!("Unknown projection alias {name}"));
                    }
                }
                column
                    .map(Node::Column)
                    .or_else(|| {
                        measurement
                            .map(|measurement| Node::Call(Scalar::Measure(measurement), Vec::new()))
                    })
                    .ok_or_else(|| format!("Unknown column {name}"))
            }
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                if ident_name(&parts[0]) != self.qualifier {
                    return Err("Unknown table qualifier".into());
                }
                self.expr(
                    &Expr::Identifier(parts[1].clone()),
                    depth + 1,
                    allow_aggregate,
                    Names::Columns,
                )
            }
            Expr::Value(value) => {
                let bytes = match &value.value {
                    Value::SingleQuotedString(value) => value.len(),
                    Value::HexStringLiteral(value) => value.len() / 2,
                    _ => 0,
                };
                self.charge_bytes(bytes)?;
                literal(&value.value).map(Node::Constant)
            }
            Expr::Nested(expr) => self.expr(expr, depth + 1, allow_aggregate, names),
            Expr::UnaryOp { op, expr }
                if matches!(
                    op,
                    UnaryOperator::Not | UnaryOperator::Minus | UnaryOperator::Plus
                ) =>
            {
                if *op == UnaryOperator::Minus {
                    if let Expr::Value(value) = expr.as_ref() {
                        if let Value::Number(number, false) = &value.value {
                            if number.bytes().all(|byte| byte.is_ascii_digit()) {
                                self.charge(1)?;
                                return format!("-{number}")
                                    .parse::<i64>()
                                    .map(|value| Node::Constant(Cell::Int(value)))
                                    .map_err(|_| "Integer literal overflow".into());
                            }
                        }
                    }
                }
                Ok(Node::Unary(
                    *op,
                    Box::new(self.expr(expr, depth + 1, allow_aggregate, names)?),
                ))
            }
            Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    BinaryOperator::Plus
                        | BinaryOperator::Minus
                        | BinaryOperator::Multiply
                        | BinaryOperator::Divide
                        | BinaryOperator::Modulo
                        | BinaryOperator::StringConcat
                        | BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::And
                        | BinaryOperator::Or
                ) =>
            {
                Ok(Node::Binary(
                    op.clone(),
                    Box::new(self.expr(left, depth + 1, allow_aggregate, names)?),
                    Box::new(self.expr(right, depth + 1, allow_aggregate, names)?),
                ))
            }
            Expr::IsNull(expr) => Ok(Node::IsNull(
                Box::new(self.expr(expr, depth + 1, allow_aggregate, names)?),
                false,
            )),
            Expr::IsNotNull(expr) => Ok(Node::IsNull(
                Box::new(self.expr(expr, depth + 1, allow_aggregate, names)?),
                true,
            )),
            Expr::Like {
                negated,
                any: false,
                expr,
                pattern,
                escape_char: None,
            } => Ok(Node::Like(
                Box::new(self.expr(expr, depth + 1, allow_aggregate, names)?),
                Box::new(self.expr(pattern, depth + 1, allow_aggregate, names)?),
                *negated,
            )),
            Expr::In {
                expr,
                target: InTarget::List(list),
                negated,
                global: false,
            } => {
                let mut nodes = Vec::new();
                for item in list {
                    if !is_literal(item) {
                        return Err("IN supports only constant literals".into());
                    }
                    nodes.push(self.expr(item, depth + 1, false, Names::Columns)?);
                }
                Ok(Node::In(
                    Box::new(self.expr(expr, depth + 1, allow_aggregate, names)?),
                    nodes,
                    *negated,
                ))
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => Ok(Node::Between(
                Box::new(self.expr(expr, depth + 1, allow_aggregate, names)?),
                Box::new(self.expr(low, depth + 1, allow_aggregate, names)?),
                Box::new(self.expr(high, depth + 1, allow_aggregate, names)?),
                *negated,
            )),
            Expr::Function(function) => self.function(function, depth, allow_aggregate, names),
            Expr::Cast {
                kind: CastKind::Cast,
                expr,
                data_type,
                format: None,
            } => {
                let function = match data_type {
                    DataType::Text => Scalar::CastText,
                    DataType::Integer(None) | DataType::Int(None) => Scalar::CastInteger,
                    DataType::Double(ExactNumberInfo::None) | DataType::DoublePrecision => {
                        Scalar::CastDouble
                    }
                    _ => return Err("CAST supports only TEXT, INTEGER and DOUBLE".into()),
                };
                Ok(Node::Call(
                    function,
                    vec![self.expr(expr, depth + 1, allow_aggregate, names)?],
                ))
            }
            Expr::Substring {
                expr,
                substring_from: Some(start),
                substring_for,
                ..
            } => {
                let mut args = vec![
                    self.expr(expr, depth + 1, allow_aggregate, names)?,
                    self.expr(start, depth + 1, allow_aggregate, names)?,
                ];
                if let Some(length) = substring_for {
                    args.push(self.expr(length, depth + 1, allow_aggregate, names)?);
                }
                Ok(Node::Call(Scalar::Substr, args))
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let operand = operand
                    .as_ref()
                    .map(|expr| {
                        self.expr(expr, depth + 1, allow_aggregate, names)
                            .map(Box::new)
                    })
                    .transpose()?;
                let mut cases = Vec::new();
                for case in conditions {
                    cases.push((
                        self.expr(&case.condition, depth + 1, allow_aggregate, names)?,
                        self.expr(&case.result, depth + 1, allow_aggregate, names)?,
                    ));
                }
                let fallback = else_result
                    .as_ref()
                    .map(|expr| {
                        self.expr(expr, depth + 1, allow_aggregate, names)
                            .map(Box::new)
                    })
                    .transpose()?;
                Ok(Node::Case(operand, cases, fallback))
            }
            _ => Err("Unsupported SQL expression".into()),
        }
    }

    fn function(
        &mut self,
        function: &Function,
        depth: usize,
        allow_aggregate: bool,
        names: Names,
    ) -> Result<Node, String> {
        let Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            within_group,
            filter,
            null_treatment,
            over,
        } = function;
        if *uses_odbc_syntax
            || *parameters != FunctionArguments::None
            || !within_group.is_empty()
            || filter.is_some()
            || null_treatment.is_some()
            || over.is_some()
        {
            return Err("Function modifiers, filters and windows are not supported".into());
        }
        let FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args,
            clauses,
        }) = args
        else {
            return Err("Only ordinary function argument lists are supported".into());
        };
        if !clauses.is_empty() {
            return Err("Function argument modifiers are not supported".into());
        }
        let name = object_name(name)?;
        let aggregate = match name.as_str() {
            "count" => Some(AggregateKind::Count),
            "sum" => Some(AggregateKind::Sum),
            "min" => Some(AggregateKind::Min),
            "max" => Some(AggregateKind::Max),
            "avg" => Some(AggregateKind::Avg),
            _ => None,
        };
        if let Some(kind) = aggregate {
            if !allow_aggregate {
                return Err("Aggregate expressions are not allowed here".into());
            }
            if args.len() != 1 {
                return Err(format!("{name} requires exactly one argument"));
            }
            let argument = match &args[0] {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if kind == AggregateKind::Count => {
                    None
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    Some(self.expr(expr, depth + 1, false, Names::Columns)?)
                }
                _ => return Err("Only COUNT accepts a wildcard argument".into()),
            };
            let slot = self.aggregates.len();
            self.aggregates.push(AggregateSpec { kind, argument });
            return Ok(Node::Aggregate(slot));
        }
        let (scalar, min, max) = if let Some(measure) = Measure::from_name(&name) {
            if self.table != Table::Data {
                return Err(format!("{name} is only supported for the data table"));
            }
            let count = measure.argument_count();
            (Scalar::Measure(measure), count, count)
        } else {
            match name.as_str() {
                "split_part" => (Scalar::SplitPart, 3, 3),
                "substr" | "substring" => (Scalar::Substr, 2, 3),
                "length" => (Scalar::Length, 1, 1),
                "hex" => (Scalar::Hex, 1, 1),
                "coalesce" => (Scalar::Coalesce, 1, MAX_NODES),
                "round" => (Scalar::Round, 1, 2),
                "analysis_time_ms" => (Scalar::AnalysisTime, 0, 0),
                _ => return Err(format!("Unknown function {name}")),
            }
        };
        if !(min..=max).contains(&args.len()) {
            return Err(format!("Invalid argument count for {name}"));
        }
        let nodes = args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    self.expr(expr, depth + 1, allow_aggregate, names)
                }
                _ => Err("Named and wildcard scalar arguments are not supported".into()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Node::Call(scalar, nodes))
    }
}

fn ident_name(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

fn object_name(name: &ObjectName) -> Result<String, String> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => Ok(ident_name(ident)),
        _ => Err("Qualified or computed object names are not supported".into()),
    }
}

fn literal(value: &Value) -> Result<Cell, String> {
    match value {
        Value::Null => Ok(Cell::Null),
        Value::Boolean(value) => Ok(Cell::Int(i64::from(*value))),
        Value::SingleQuotedString(value) => Ok(Cell::Text(value.clone())),
        Value::HexStringLiteral(value) => hex::decode(value)
            .map(Cell::Bytes)
            .map_err(|_| "Invalid hexadecimal literal".into()),
        Value::Number(value, false) if value.bytes().all(|byte| byte.is_ascii_digit()) => value
            .parse::<i64>()
            .map(Cell::Int)
            .map_err(|_| "Integer literal overflow".into()),
        Value::Number(value, false) => {
            Cell::float(value.parse().map_err(|_| "Invalid numeric literal")?)
        }
        _ => Err("Unsupported SQL literal".into()),
    }
}

fn is_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) => true,
        Expr::Nested(expr)
        | Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => is_literal(expr),
        _ => false,
    }
}

fn measure(node: &Node) -> (usize, usize, bool, usize) {
    let children: Vec<&Node> = match node {
        Node::Unary(_, node) | Node::IsNull(node, _) => vec![node],
        Node::Binary(_, a, b) | Node::Like(a, b, _) => vec![a, b],
        Node::In(node, args, _) => std::iter::once(node.as_ref()).chain(args.iter()).collect(),
        Node::Between(a, b, c, _) => vec![a, b, c],
        Node::Call(_, args) => args.iter().collect(),
        Node::Case(operand, cases, fallback) => operand
            .iter()
            .map(Box::as_ref)
            .chain(cases.iter().flat_map(|(a, b)| [a, b]))
            .chain(fallback.iter().map(Box::as_ref))
            .collect(),
        _ => Vec::new(),
    };
    let mut count = 1;
    let mut height = 1;
    let mut has_aggregate = matches!(node, Node::Aggregate(_));
    let mut bytes = match node {
        Node::Constant(value) => value.payload_bytes(),
        _ => 0,
    };
    for child in children {
        let (n, d, a, payload) = measure(child);
        count += n;
        height = height.max(d + 1);
        has_aggregate |= a;
        bytes += payload;
    }
    (count, height, has_aggregate, bytes)
}

fn validate_query(query: &Query) -> Result<(), String> {
    let Query {
        with,
        body: _,
        order_by: _,
        limit_clause: _,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    if with.is_some()
        || fetch.is_some()
        || !locks.is_empty()
        || for_clause.is_some()
        || settings.is_some()
        || format_clause.is_some()
        || !pipe_operators.is_empty()
    {
        return Err("Unsupported SELECT query modifier".into());
    }
    Ok(())
}

fn validate_select(select: &Select) -> Result<(), String> {
    let Select {
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers,
        top,
        top_before_distinct: _,
        projection: _,
        exclude,
        into,
        from: _,
        lateral_views,
        prewhere,
        selection: _,
        connect_by,
        group_by: _,
        cluster_by,
        distribute_by,
        sort_by,
        having: _,
        named_window,
        qualify,
        window_before_qualify: _,
        value_table_mode,
        flavor,
    } = select;
    if !optimizer_hints.is_empty()
        || distinct.is_some()
        || select_modifiers.is_some()
        || top.is_some()
        || exclude.is_some()
        || into.is_some()
        || !lateral_views.is_empty()
        || prewhere.is_some()
        || !connect_by.is_empty()
        || !cluster_by.is_empty()
        || !distribute_by.is_empty()
        || !sort_by.is_empty()
        || !named_window.is_empty()
        || qualify.is_some()
        || value_table_mode.is_some()
        || *flavor != SelectFlavor::Standard
    {
        return Err("Unsupported SELECT modifier".into());
    }
    Ok(())
}

fn validate_table(select: &Select) -> Result<(Table, String), String> {
    if select.from.is_empty() {
        return Err("FROM is required; use FROM data or FROM meta".into());
    }
    let [table] = select.from.as_slice() else {
        return Err("SELECT supports one source table: data or meta".into());
    };
    if !table.joins.is_empty() {
        return Err("JOIN is not supported".into());
    }
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = &table.relation
    else {
        return Err("Only FROM data or FROM meta with an optional alias is supported".into());
    };
    let source_name = object_name(name)?;
    let table = match source_name.as_str() {
        "data" | "rdb" => Table::Data,
        "meta" => Table::Meta,
        _ => return Err("Unknown source table; use data or meta".into()),
    };
    if args.is_some()
        || !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
        || sample.is_some()
        || !index_directives.is_empty()
        || inheritance.is_some()
    {
        return Err("Unsupported source table or table modifier".into());
    }
    if let Some(TableAlias {
        explicit: _,
        name,
        columns,
        at,
    }) = alias
    {
        if !columns.is_empty() || at.is_some() {
            return Err("Table column and index aliases are not supported".into());
        }
        return Ok((table, ident_name(name)));
    }
    Ok((table, source_name))
}

fn validate_wildcard(options: &WildcardAdditionalOptions) -> Result<(), String> {
    let WildcardAdditionalOptions {
        wildcard_token: _,
        opt_ilike,
        opt_exclude,
        opt_except,
        opt_replace,
        opt_rename,
        opt_alias,
    } = options;
    if opt_ilike.is_some()
        || opt_exclude.is_some()
        || opt_except.is_some()
        || opt_replace.is_some()
        || opt_rename.is_some()
        || opt_alias.is_some()
    {
        return Err("Wildcard modifiers are not supported".into());
    }
    Ok(())
}
