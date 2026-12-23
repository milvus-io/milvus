//! Boolean syntax for a single text match: words, `AND`, `OR`, `NOT` and
//! parentheses. Precedence is `NOT` > `AND` > `OR`; operators are uppercase
//! only, so `and` is an ordinary word.

use crate::error::{Result, TantivyBindingError};

/// Parentheses and `NOT` recurse; the limit keeps hostile input from
/// overflowing the stack here and in the executor.
pub(crate) const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BoolExpr {
    /// Raw text; the field analyzer may split it into any number of tokens.
    Term(String),
    And(Vec<BoolExpr>),
    Or(Vec<BoolExpr>),
    Not(Box<BoolExpr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token<'a> {
    Open,
    Close,
    And,
    Or,
    Not,
    Word(&'a str),
}

fn invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(TantivyBindingError::InvalidArgument(format!(
        "invalid boolean text query: {}",
        message.into()
    )))
}

fn next_token(input: &str) -> Result<Option<(Token<'_>, &str)>> {
    let input = input.trim_start();
    let Some(first) = input.chars().next() else {
        return Ok(None);
    };
    match first {
        '(' => return Ok(Some((Token::Open, &input[1..]))),
        ')' => return Ok(Some((Token::Close, &input[1..]))),
        '"' => return invalid("quoted phrases are not supported"),
        _ => {}
    }
    let end = input
        .find(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | '"'))
        .unwrap_or(input.len());
    let (word, rest) = input.split_at(end);
    let token = match word {
        "AND" => Token::And,
        "OR" => Token::Or,
        "NOT" => Token::Not,
        _ => Token::Word(word),
    };
    Ok(Some((token, rest)))
}

struct Parser<'a> {
    current: Option<Token<'a>>,
    rest: &'a str,
}

impl<'a> Parser<'a> {
    fn advance(&mut self) -> Result<()> {
        match next_token(self.rest)? {
            Some((token, rest)) => {
                self.current = Some(token);
                self.rest = rest;
            }
            None => self.current = None,
        }
        Ok(())
    }

    fn or(&mut self, depth: usize) -> Result<BoolExpr> {
        let mut children = Vec::new();
        loop {
            match self.and(depth)? {
                BoolExpr::Or(nested) => children.extend(nested),
                child => children.push(child),
            }
            if self.current != Some(Token::Or) {
                break;
            }
            self.advance()?;
        }
        Ok(unwrap_single(children, BoolExpr::Or))
    }

    fn and(&mut self, depth: usize) -> Result<BoolExpr> {
        let mut children = Vec::new();
        loop {
            match self.unary(depth)? {
                BoolExpr::And(nested) => children.extend(nested),
                child => children.push(child),
            }
            if self.current != Some(Token::And) {
                break;
            }
            self.advance()?;
        }
        Ok(unwrap_single(children, BoolExpr::And))
    }

    fn unary(&mut self, depth: usize) -> Result<BoolExpr> {
        let nested = matches!(self.current, Some(Token::Not | Token::Open));
        if nested && depth >= MAX_DEPTH {
            return invalid(format!("nested deeper than {}", MAX_DEPTH));
        }
        match self.current {
            Some(Token::Word(word)) => {
                self.advance()?;
                Ok(BoolExpr::Term(word.to_string()))
            }
            Some(Token::Not) => {
                self.advance()?;
                Ok(BoolExpr::Not(Box::new(self.unary(depth + 1)?)))
            }
            Some(Token::Open) => {
                self.advance()?;
                let inner = self.or(depth + 1)?;
                if self.current != Some(Token::Close) {
                    return invalid("expected ')' or an operator");
                }
                self.advance()?;
                Ok(inner)
            }
            Some(token) => invalid(format!("expected a word, got {:?}", token)),
            None => invalid("unexpected end of query"),
        }
    }
}

fn unwrap_single(mut children: Vec<BoolExpr>, combine: fn(Vec<BoolExpr>) -> BoolExpr) -> BoolExpr {
    if children.len() == 1 {
        children.remove(0)
    } else {
        combine(children)
    }
}

pub(crate) fn parse(query: &str) -> Result<BoolExpr> {
    let mut parser = Parser {
        current: None,
        rest: query,
    };
    parser.advance()?;
    let expr = parser.or(0)?;
    match parser.current {
        None => Ok(expr),
        Some(token) => invalid(format!("expected an operator, got {:?}", token)),
    }
}
