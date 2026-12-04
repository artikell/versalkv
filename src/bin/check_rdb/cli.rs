use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RdbOutputFormat {
    Table,
    Info,
    Csv,
    Tsv,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RdbSqlInput {
    Inline(String),
    File(PathBuf),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RdbCheckOptions {
    pub file: PathBuf,
    pub show_stats: bool,
    pub format: RdbOutputFormat,
    pub output_file: Option<PathBuf>,
    pub sql: Option<RdbSqlInput>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RdbCliAction {
    Help,
    Version,
    Check(RdbCheckOptions),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RdbCliError {
    Usage,
}

pub fn parse_args(args: &[String]) -> Result<RdbCliAction, RdbCliError> {
    if matches!(args.first().map(String::as_str), Some("-v" | "--version")) {
        return Ok(RdbCliAction::Version);
    }
    let mut parser = OptionParser::new(args);
    parser.parse()
}

struct OptionParser<'a> {
    args: &'a [String],
    index: usize,
    file: Option<PathBuf>,
    show_stats: bool,
    format: RdbOutputFormat,
    output_file: Option<PathBuf>,
    sql: Option<RdbSqlInput>,
}

impl<'a> OptionParser<'a> {
    fn new(args: &'a [String]) -> Self {
        Self {
            args,
            index: 0,
            file: None,
            show_stats: false,
            format: RdbOutputFormat::Table,
            output_file: None,
            sql: None,
        }
    }

    fn parse(&mut self) -> Result<RdbCliAction, RdbCliError> {
        while let Some(argument) = self.args.get(self.index) {
            match argument.as_str() {
                "-h" | "--help" => return Ok(RdbCliAction::Help),
                "--stats" => self.show_stats = true,
                "--format" => self.parse_format()?,
                "--output" => self.parse_output()?,
                "--sql" => self.parse_sql(false)?,
                "--sql-file" => self.parse_sql(true)?,
                _ if self.file.is_none() => self.file = Some(PathBuf::from(argument)),
                _ => return Err(RdbCliError::Usage),
            }
            self.index += 1;
        }
        let file = self.file.take().ok_or(RdbCliError::Usage)?;
        if self.sql.is_some() && (self.show_stats || self.format == RdbOutputFormat::Info)
            || self.sql.is_none() && self.format == RdbOutputFormat::Tsv
        {
            return Err(RdbCliError::Usage);
        }
        Ok(RdbCliAction::Check(RdbCheckOptions {
            file,
            show_stats: self.show_stats,
            format: self.format,
            output_file: self.output_file.take(),
            sql: self.sql.take(),
        }))
    }

    fn parse_format(&mut self) -> Result<(), RdbCliError> {
        self.index += 1;
        self.format = match self.args.get(self.index).map(String::as_str) {
            Some("table") => RdbOutputFormat::Table,
            Some("info") => RdbOutputFormat::Info,
            Some("csv") => RdbOutputFormat::Csv,
            Some("tsv") => RdbOutputFormat::Tsv,
            _ => return Err(RdbCliError::Usage),
        };
        Ok(())
    }

    fn parse_output(&mut self) -> Result<(), RdbCliError> {
        let value = self.parse_value()?;
        self.output_file = Some(PathBuf::from(value));
        Ok(())
    }

    fn parse_sql(&mut self, is_file: bool) -> Result<(), RdbCliError> {
        if self.sql.is_some() {
            return Err(RdbCliError::Usage);
        }
        let value = self.parse_value()?;
        self.sql = Some(if is_file {
            RdbSqlInput::File(PathBuf::from(value))
        } else {
            RdbSqlInput::Inline(value.clone())
        });
        Ok(())
    }

    fn parse_value(&mut self) -> Result<&String, RdbCliError> {
        self.index += 1;
        let value = self.args.get(self.index).ok_or(RdbCliError::Usage)?;
        if matches!(
            value.as_str(),
            "-h" | "--help"
                | "-v"
                | "--version"
                | "--stats"
                | "--format"
                | "--output"
                | "--sql"
                | "--sql-file"
        ) {
            return Err(RdbCliError::Usage);
        }
        Ok(value)
    }
}
