//! Arithmetic formulas over series letters. Validation and compilation share
//! this grammar: series letters `A`–`Z`, decimal literals, binary `+ - * /`,
//! unary signs, and nonempty parenthesized expressions. Whitespace separates
//! tokens. Implicit multiplication, exponent notation and trailing decimal
//! points are rejected. The tree is the only SQL source; formula text is never
//! interpolated.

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

/// Parse `formula` against the first `series` letters.
pub(crate) fn parse(formula: &str, series: usize) -> Result<Formula, InsightError> {
    let mut parser = Parser {
        formula,
        bytes: formula.as_bytes(),
        series,
        i: 0,
        saw_series: false,
    };
    let expr = parser.expression(0)?;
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

    fn expression(&mut self, min_power: u8) -> Result<Formula, InsightError> {
        self.skip();
        let mut left = self.unary()?;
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
            let right = self.expression(power + 1)?;
            left = Formula::Binary {
                op: op as char,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn unary(&mut self) -> Result<Formula, InsightError> {
        self.skip();
        let c = *self.bytes.get(self.i).ok_or_else(|| self.syntax())?;
        if matches!(c, b'+' | b'-') {
            self.i += 1;
            return Ok(Formula::Unary {
                op: c as char,
                expr: Box::new(self.unary()?),
            });
        }
        if c == b'(' {
            self.i += 1;
            let inner = self.expression(0)?;
            self.skip();
            if self.bytes.get(self.i) != Some(&b')') {
                return Err(self.syntax());
            }
            self.i += 1;
            return Ok(inner);
        }
        self.atom()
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
