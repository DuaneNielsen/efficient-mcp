//! SQL accepted by the portable application interface.
use crate::{DbError, DbResult};
use sqlparser::{
    ast::{AlterTableOperation, ColumnDef, DataType, Statement},
    dialect::SQLiteDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};

fn invalid(msg: impl Into<String>) -> DbError {
    DbError::Other(msg.into())
}

fn translate_column(col: &mut ColumnDef, postgres: bool) -> DbResult<()> {
    let mapped = match col.data_type {
        DataType::Integer(None) => DataType::BigInt(None),
        DataType::Real => DataType::DoublePrecision,
        DataType::Text => DataType::Text,
        DataType::Boolean => DataType::Boolean,
        DataType::Blob(None) => DataType::Bytea,
        ref ty => return Err(invalid(format!("non-portable column type {ty}"))),
    };
    if postgres {
        col.data_type = mapped;
    }
    Ok(())
}

pub fn lint(sql: &str) -> DbResult<()> {
    prepare(sql, false, None).map(drop)
}

pub(crate) fn prepare(sql: &str, postgres: bool, arity: Option<usize>) -> DbResult<String> {
    let dialect = SQLiteDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()
        .map_err(|e| invalid(e.to_string()))?;
    let mut translated = String::with_capacity(sql.len());
    let mut last = 0;
    let mut line_offsets = vec![0];
    line_offsets.extend(sql.match_indices('\n').map(|(i, _)| i + 1));
    let mut count = 0;
    let mut prev = String::new();
    let mut insert_or = false;
    let mut tokens = tokens
        .into_iter()
        .filter(|i| !matches!(i.token, Token::Whitespace(_)))
        .peekable();
    while let Some(item) = tokens.next() {
        let token = item.token;
        if let Token::Word(w) = &token {
            let word = w.value.to_ascii_uppercase();
            if w.quote_style.is_none() {
                let call = tokens
                    .peek()
                    .is_some_and(|i| matches!(i.token, Token::LParen));
                if insert_or
                    || matches!(
                        word.as_str(),
                        "PRAGMA"
                            | "AUTOINCREMENT"
                            | "ROWID"
                            | "_ROWID_"
                            | "GLOB"
                            | "SQLITE_MASTER"
                            | "SQLITE_SCHEMA"
                            | "NOCASE"
                            | "REPLACE"
                            | "ILIKE"
                            | "RETURNING"
                            | "WITHOUT"
                    )
                    || (call
                        && (word.starts_with("JSON_")
                            || matches!(
                                word.as_str(),
                                "JULIANDAY"
                                    | "DATE"
                                    | "DATETIME"
                                    | "STRFTIME"
                                    | "LAST_INSERT_ROWID"
                            )))
                    || word.starts_with("PRAGMA_")
                {
                    let construct = if insert_or {
                        format!("INSERT OR {word}")
                    } else {
                        word
                    };
                    return Err(invalid(format!(
                        "non-portable {construct} at {}",
                        item.span.start
                    )));
                }
            }
            insert_or = prev == "INSERT" && word == "OR";
            prev = word;
        } else {
            prev.clear();
            insert_or = false;
        }
        if matches!(
            token.to_string().as_str(),
            "->" | "->>" | "#>" | "#>>" | "::" | "@>" | "<@" | "~" | "~*" | "!~" | "!~*"
        ) {
            return Err(invalid(format!(
                "non-portable operator {token} at {}",
                item.span.start
            )));
        }
        match token {
            Token::Placeholder(ref p) if p == "?" => {
                count += 1;
                if postgres {
                    let loc = item.span.start;
                    let line = line_offsets[(loc.line - 1) as usize];
                    let offset = line
                        + sql[line..]
                            .char_indices()
                            .nth((loc.column - 1) as usize)
                            .ok_or_else(|| invalid("invalid placeholder span"))?
                            .0;
                    translated.push_str(&sql[last..offset]);
                    translated.push_str(&format!("${count}"));
                    last = offset + 1;
                }
            }
            Token::Placeholder(p) => {
                return Err(invalid(format!(
                    "non-portable parameter {p} at {}",
                    item.span.start
                )));
            }
            _ => {}
        }
    }
    translated.push_str(&sql[last..]);
    if arity.is_some_and(|n| n != count) {
        return Err(invalid(format!("expected {count} SQL parameters")));
    }
    let mut stmts = Parser::parse_sql(&dialect, sql).map_err(|e| invalid(e.to_string()))?;
    if stmts.len() != 1 {
        return Err(invalid("expected one SQL statement"));
    }
    let mut stmt = stmts.pop().unwrap();
    match &mut stmt {
        Statement::Query(_)
        | Statement::Insert(_)
        | Statement::Update { .. }
        | Statement::Delete(_)
        | Statement::CreateIndex(_) => {}
        Statement::CreateTable(table) => {
            for col in &mut table.columns {
                translate_column(col, postgres)?;
            }
            if postgres {
                return Ok(stmt.to_string());
            }
        }
        Statement::AlterTable { operations, .. } => {
            for op in operations {
                match op {
                    AlterTableOperation::AddColumn { column_def, .. } => {
                        translate_column(column_def, postgres)?
                    }
                    other => return Err(invalid(format!("non-portable ALTER TABLE {other}"))),
                }
            }
            if postgres {
                return Ok(stmt.to_string());
            }
        }
        _ => {
            return Err(invalid(format!(
                "unsupported SQL statement {}",
                sql.split_whitespace().next().unwrap_or("")
            )));
        }
    }
    Ok(translated)
}
