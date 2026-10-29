//! Arithmetic formulas over series letters. Validation and compilation share
//! this grammar: series letters `A`–`Z`, decimal literals, binary `+ - * /`,
//! unary signs, and nonempty parenthesized expressions. Whitespace separates
//! tokens. Implicit multiplication, exponent notation and trailing decimal
//! points are rejected. The tree is the only SQL source; formula text is never
//! interpolated. Depth is capped so hostile nesting is a syntax error, never a
//! stack overflow.

use crate::error::InsightError;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Formula {
    Series(usize),
    /// Original decimal text. Compilation binds it; it is not SQL text.
    Number(String),
    Unary {
        op: char,
        expr: Box<Formula>,
    },
    Binary {
        op: char,
        left: Box<Formula>,
        right: Box<Formula>,
    },
}

/// Deepest parser nesting and formula tree accepted. Bounds the parser's own
/// recursion and the recursive drop and SQL walk of every accepted tree.
const MAX_DEPTH: usize = 128;

/// Parse `formula` against the first `series` letters.
pub(crate) fn parse(formula: &str, series: usize) -> Result<Formula, InsightError> {
    let mut parser = Parser {
        formula,
        bytes: formula.as_bytes(),
        series,
        i: 0,
        saw_series: false,
    };
    let (expr, _) = parser.expression(0, 0)?;
    parser.skip();
    if parser.i != parser.bytes.len() {
        return Err(parser.syntax());
    }
    if !parser.saw_series {
        return Err(InsightError::FormulaWithoutSeries {
            formula: formula.to_owned(),
        });
    }
    Ok(expr)
}

struct Parser<'a> {
    formula: &'a str,
    bytes: &'a [u8],
    series: usize,
    i: usize,
    saw_series: bool,
}

impl Parser<'_> {
    fn syntax(&self) -> InsightError {
        InsightError::FormulaSyntax {
            formula: self.formula.to_owned(),
        }
    }

    fn skip(&mut self) {
        while self.bytes.get(self.i).is_some_and(u8::is_ascii_whitespace) {
            self.i += 1;
        }
    }

    fn expression(
        &mut self,
        min_power: u8,
        depth: usize,
    ) -> Result<(Formula, usize), InsightError> {
        if depth > MAX_DEPTH {
            return Err(self.syntax());
        }
        self.skip();
        let (mut left, mut left_depth) = self.unary(depth)?;
        loop {
            self.skip();
            let Some(op) = self.bytes.get(self.i).copied() else {
                break;
            };
            if !matches!(op, b'+' | b'-' | b'*' | b'/') {
                break;
            }
            let power = if matches!(op, b'*' | b'/') { 2 } else { 1 };
            if power < min_power {
                break;
            }
            self.i += 1;
            let (right, right_depth) = self.expression(power + 1, depth + 1)?;
            let node_depth = 1 + left_depth.max(right_depth);
            if node_depth > MAX_DEPTH {
                return Err(self.syntax());
            }
            left_depth = node_depth;
            left = Formula::Binary {
                op: op as char,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok((left, left_depth))
    }

    fn unary(&mut self, depth: usize) -> Result<(Formula, usize), InsightError> {
        if depth > MAX_DEPTH {
            return Err(self.syntax());
        }
        self.skip();
        let c = *self.bytes.get(self.i).ok_or_else(|| self.syntax())?;
        if matches!(c, b'+' | b'-') {
            self.i += 1;
            let (expr, expr_depth) = self.unary(depth + 1)?;
            let node_depth = 1 + expr_depth;
            if node_depth > MAX_DEPTH {
                return Err(self.syntax());
            }
            return Ok((
                Formula::Unary {
                    op: c as char,
                    expr: Box::new(expr),
                },
                node_depth,
            ));
        }
        if c == b'(' {
            self.i += 1;
            let (inner, inner_depth) = self.expression(0, depth + 1)?;
            self.skip();
            if self.bytes.get(self.i) != Some(&b')') {
                return Err(self.syntax());
            }
            self.i += 1;
            return Ok((inner, inner_depth));
        }
        Ok((self.atom()?, 1))
    }

    fn atom(&mut self) -> Result<Formula, InsightError> {
        let start = self.i;
        let c = *self.bytes.get(self.i).ok_or_else(|| self.syntax())?;
        if c.is_ascii_uppercase() {
            let letter = c as char;
            if usize::from(c - b'A') >= self.series {
                return Err(InsightError::UnknownSeries {
                    formula: self.formula.to_owned(),
                    letter,
                });
            }
            self.i += 1;
            self.saw_series = true;
            return Ok(Formula::Series(usize::from(c - b'A')));
        }
        if !(c.is_ascii_digit() || c == b'.') {
            return Err(self.syntax());
        }
        while self.bytes.get(self.i).is_some_and(u8::is_ascii_digit) {
            self.i += 1;
        }
        if self.bytes.get(self.i) == Some(&b'.') {
            self.i += 1;
            let fraction = self.i;
            while self.bytes.get(self.i).is_some_and(u8::is_ascii_digit) {
                self.i += 1;
            }
            if self.i == fraction {
                return Err(self.syntax());
            }
        }
        if self.i == start {
            return Err(self.syntax());
        }
        Ok(Formula::Number(self.formula[start..self.i].to_owned()))
    }
}
