//! The RE2 subset cleaning patterns are checked against.
//!
//! Cleaning runs in ClickHouse's RE2 (`replaceRegexpAll`). The pattern is parsed
//! by `regex-syntax`, which reads Rust's dialect, so this module refuses what RE2
//! refuses or reads as something else: the `x`, `u` and `R` flags; the `\u` and
//! `\U` escapes; the `\<` and `\>` word edges (RE2 reads them as literals); the
//! `\b{..}` and `\B{..}` bounds; Unicode property classes; class set operators
//! and a class nested in a class (RE2 reads their operators and `[` as literals);
//! a counted repetition that is not canonical decimal (`{1, 6}`, `{01}`), which
//! RE2 reads literally; a capture name outside ASCII letters, digits and `_`
//! (RE2's name rules are Unicode and not modelled here); a repetition of a
//! repetition; a count above 1000; and nested counts whose product exceeds 1000.
//! `\p` and `\P` are refused by policy: RE2 accepts them, but their names are not
//! checked here. Every accepted pattern has one parse structure in both dialects,
//! and a pattern `regex-syntax` itself rejects (for example `\Q..\E`, which RE2
//! takes) is refused too, so the accepted set is narrower than RE2's. Matching is
//! RE2's, so `\d`, `\w`, `\s` and `\b` are ASCII there, and [`match_bound`] counts
//! a pattern's least match in those bytes. The check is syntactic;
//! RE2's compiled-size cap is not modelled.

use regex_syntax::ast::{self, Ast, RepetitionKind, RepetitionRange};

/// The largest count RE2 takes in one counted repetition, and the largest
/// product of counts along a chain of nested counted repetitions.
const RE2_REPEAT_MAX: u64 = 1000;

const UNICODE_CLASS: &str = r"Unicode property classes (`\p`, `\P`) are not accepted";
const SET_OPERATOR: &str = "class set operators are Rust-only; RE2 reads them as literals";
const NESTED_CLASS: &str = "a class nested in a class is Rust-only; RE2 reads its `[` literally";
const UNICODE_ESCAPE: &str = r"`\u` and `\U` escapes are Rust-only; RE2 reads only `\x`";
const WORD_EDGE: &str = r"`\<` and `\>` are Rust-only; RE2 reads them as literals";
const BOUNDS: &str = r"`\b{..}` and `\B{..}` bounds are Rust-only";
const NESTED_REPEAT: &str = "a repetition of a repetition is not RE2 syntax";
const COUNT_FORM: &str = "a counted repetition takes no spaces or leading zeros";
const CAPTURE_NAME: &str = "a capture name holds only ASCII letters, digits and `_`";

/// Checks `pattern` against the RE2 subset. On success returns its number of
/// capturing groups, which bounds the group references an alias may make.
pub(crate) fn check(pattern: &str) -> Result<u32, String> {
    let tree = ast::parse::Parser::new()
        .parse(pattern)
        .map_err(|error| error.to_string())?;
    let mut checker = Checker { pattern, groups: 0 };
    checker.node(&tree, 1)?;
    Ok(checker.groups)
}

struct Checker<'a> {
    pattern: &'a str,
    groups: u32,
}

impl Checker<'_> {
    /// The source text of a node. Escapes are told apart by it: `\<` is a word
    /// edge in the AST, and `\b` a plain boundary.
    fn source(&self, span: &ast::Span) -> &str {
        &self.pattern[span.start.offset..span.end.offset]
    }

    /// Walks `node`. `repeats` is the product of the counts of the counted
    /// repetitions around it.
    fn node(&mut self, node: &Ast, repeats: u64) -> Result<(), String> {
        match node {
            Ast::Empty(_) | Ast::Dot(_) | Ast::ClassPerl(_) => Ok(()),
            Ast::Literal(literal) => self.literal(literal),
            Ast::Flags(flags) => self.flag_items(&flags.flags),
            Ast::Assertion(assertion) => self.assertion(assertion),
            Ast::ClassUnicode(_) => Err(UNICODE_CLASS.into()),
            Ast::ClassBracketed(class) => self.class_set(&class.kind),
            Ast::Repetition(repetition) => self.repetition(repetition, repeats),
            Ast::Group(group) => {
                match &group.kind {
                    ast::GroupKind::CaptureIndex(_) => self.groups += 1,
                    ast::GroupKind::CaptureName { name, .. } => {
                        if !name
                            .name
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '_')
                        {
                            return Err(CAPTURE_NAME.into());
                        }
                        self.groups += 1;
                    }
                    ast::GroupKind::NonCapturing(flags) => self.flag_items(flags)?,
                }
                let inner: &Ast = &group.ast;
                self.node(inner, repeats)
            }
            Ast::Alternation(alternation) => alternation
                .asts
                .iter()
                .try_for_each(|child| self.node(child, repeats)),
            Ast::Concat(concat) => concat
                .asts
                .iter()
                .try_for_each(|child| self.node(child, repeats)),
        }
    }

    fn literal(&self, literal: &ast::Literal) -> Result<(), String> {
        let source = self.source(&literal.span);
        if source.starts_with(r"\u") || source.starts_with(r"\U") {
            return Err(UNICODE_ESCAPE.into());
        }
        Ok(())
    }

    fn assertion(&self, assertion: &ast::Assertion) -> Result<(), String> {
        let source = self.source(&assertion.span);
        if source == r"\<" || source == r"\>" {
            return Err(WORD_EDGE.into());
        }
        if source.starts_with(r"\b{") || source.starts_with(r"\B{") {
            return Err(BOUNDS.into());
        }
        Ok(())
    }

    fn flag_items(&self, flags: &ast::Flags) -> Result<(), String> {
        for item in &flags.items {
            let ast::FlagsItemKind::Flag(flag) = &item.kind else {
                continue;
            };
            if let ast::Flag::Unicode | ast::Flag::CRLF | ast::Flag::IgnoreWhitespace = flag {
                return Err(format!(
                    "the `{}` flag is Rust-only; RE2 takes i, m, s and U",
                    self.source(&item.span)
                ));
            }
        }
        Ok(())
    }

    fn class_set(&self, set: &ast::ClassSet) -> Result<(), String> {
        match set {
            ast::ClassSet::Item(item) => self.class_item(item),
            ast::ClassSet::BinaryOp(_) => Err(SET_OPERATOR.into()),
        }
    }

    fn class_item(&self, item: &ast::ClassSetItem) -> Result<(), String> {
        match item {
            ast::ClassSetItem::Empty(_)
            | ast::ClassSetItem::Ascii(_)
            | ast::ClassSetItem::Perl(_) => Ok(()),
            ast::ClassSetItem::Literal(literal) => self.literal(literal),
            ast::ClassSetItem::Range(range) => {
                self.literal(&range.start)?;
                self.literal(&range.end)
            }
            ast::ClassSetItem::Union(union) => union
                .items
                .iter()
                .try_for_each(|child| self.class_item(child)),
            ast::ClassSetItem::Unicode(_) => Err(UNICODE_CLASS.into()),
            ast::ClassSetItem::Bracketed(_) => Err(NESTED_CLASS.into()),
        }
    }

    fn repetition(&mut self, repetition: &ast::Repetition, repeats: u64) -> Result<(), String> {
        let inner: &Ast = &repetition.ast;
        if matches!(inner, Ast::Repetition(_)) {
            return Err(NESTED_REPEAT.into());
        }
        // regex-syntax reads `{1, 6}` and `{01}` as counts; RE2 requires
        // canonical decimal bounds and reads anything else as literal text, so
        // the rule would silently never match.
        let op = self.source(&repetition.op.span);
        if !counted_repetition_is_re2(op) {
            return Err(COUNT_FORM.into());
        }
        // Only counted repetitions divide RE2's budget; `*`, `+` and `?` count 0.
        let count = match &repetition.op.kind {
            RepetitionKind::Range(range) => range_count(range),
            _ => 0,
        };
        if count > RE2_REPEAT_MAX {
            return Err(format!(
                "a counted repetition above {RE2_REPEAT_MAX} is not RE2 syntax"
            ));
        }
        let product = if count == 0 { repeats } else { repeats * count };
        if product > RE2_REPEAT_MAX {
            return Err(format!(
                "nested counted repetitions multiply above {RE2_REPEAT_MAX}, which RE2 refuses"
            ));
        }
        self.node(inner, product)
    }
}

/// Whether a repetition operator's source is the canonical counted form RE2
/// reads as a count: `{n}`, `{n,}` or `{n,m}`, with a decimal of no leading
/// zeros. `*`, `+` and `?` carry no braces and pass.
fn counted_repetition_is_re2(op: &str) -> bool {
    let op = op.strip_suffix('?').unwrap_or(op);
    let Some(inner) = op.strip_prefix('{').and_then(|rest| rest.strip_suffix('}')) else {
        return true;
    };
    let mut bounds = inner.split(',');
    match (bounds.next(), bounds.next(), bounds.next()) {
        (Some(low), None, _) => decimal_is_re2(low),
        (Some(low), Some(high), None) => {
            decimal_is_re2(low) && (high.is_empty() || decimal_is_re2(high))
        }
        _ => false,
    }
}

/// Whether `digits` is a decimal RE2 reads as a number: non-empty, digits only,
/// and not padded with a leading zero.
fn decimal_is_re2(digits: &str) -> bool {
    !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && (digits.len() == 1 || !digits.starts_with('0'))
}

/// The count RE2 divides its budget by: a bound, or the minimum of `{n,}`.
fn range_count(range: &RepetitionRange) -> u64 {
    match range {
        RepetitionRange::Exactly(n) | RepetitionRange::AtLeast(n) => u64::from(*n),
        RepetitionRange::Bounded(_, max) => u64::from(*max),
    }
}

/// Whether `node` can match the empty string, and the least bytes one of its
/// matches needs, under RE2. Perl classes are ASCII: `\s` is the six
/// characters RE2 names, never Rust's Unicode whitespace, so a negated `\s`
/// matches a one-byte character Rust's HIR says needs four.
pub(crate) fn match_bound(node: &Ast) -> (bool, u64) {
    match node {
        Ast::Empty(_) => (true, 0),
        Ast::Literal(_)
        | Ast::Dot(_)
        | Ast::Assertion(_)
        | Ast::ClassPerl(_)
        | Ast::ClassUnicode(_) => (false, 1),
        Ast::Flags(_) => (true, 0),
        Ast::ClassBracketed(class) => class_bound(&class.kind, class.negated),
        Ast::Repetition(repetition) => {
            let (inner_empty, inner_min) = match_bound(&repetition.ast);
            let (min_count, count_empty) = match &repetition.op.kind {
                RepetitionKind::ZeroOrOne | RepetitionKind::ZeroOrMore => (0_u64, true),
                RepetitionKind::OneOrMore => (1, false),
                RepetitionKind::Range(range) => match range {
                    RepetitionRange::Exactly(count) => (u64::from(*count), *count == 0),
                    RepetitionRange::AtLeast(count) => (u64::from(*count), *count == 0),
                    RepetitionRange::Bounded(from, _) => (u64::from(*from), *from == 0),
                },
            };
            let empty = count_empty || (inner_empty && min_count > 0);
            (empty || min_count == 0, inner_min.saturating_mul(min_count))
        }
        Ast::Group(group) => match_bound(&group.ast),
        Ast::Concat(concat) => concat.asts.iter().fold((true, 0), |(empty, bytes), child| {
            let (child_empty, child_min) = match_bound(child);
            (empty && child_empty, bytes.saturating_add(child_min))
        }),
        Ast::Alternation(alternation) => {
            alternation
                .asts
                .iter()
                .fold((false, u64::MAX), |(empty, bytes), child| {
                    let (child_empty, child_min) = match_bound(child);
                    (empty || child_empty, bytes.min(child_min))
                })
        }
    }
}

/// The bound of a bracketed class. A negated class matches some byte outside
/// it, and RE2's ASCII classes leave such a byte, so the match needs one.
/// An unnegated class needs one byte when it holds anything, and nothing when
/// it is empty.
fn class_bound(set: &ast::ClassSet, negated: bool) -> (bool, u64) {
    if negated || class_nonempty(set) {
        (false, 1)
    } else {
        (true, 0)
    }
}

/// Whether a class holds at least one character. An empty class matches
/// nothing, which the growth bound reads as able to match empty.
fn class_nonempty(set: &ast::ClassSet) -> bool {
    match set {
        ast::ClassSet::Item(item) => class_item_nonempty(item),
        ast::ClassSet::BinaryOp(_) => true,
    }
}

fn class_item_nonempty(item: &ast::ClassSetItem) -> bool {
    match item {
        ast::ClassSetItem::Empty(_) => false,
        ast::ClassSetItem::Literal(_)
        | ast::ClassSetItem::Range(_)
        | ast::ClassSetItem::Ascii(_)
        | ast::ClassSetItem::Unicode(_)
        | ast::ClassSetItem::Perl(_)
        | ast::ClassSetItem::Bracketed(_) => true,
        ast::ClassSetItem::Union(union) => union.items.iter().any(class_item_nonempty),
    }
}
