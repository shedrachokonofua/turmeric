use crate::formula::Formula;

use crate::error::InsightError;

use super::{Parameter, bind};

/// Largest SQL expression one formula may render to. Division emits its right
/// subtree three times, so a right-nested chain grows 3^depth; the parser's
/// depth bound alone still lets a short formula request megabytes of SQL. Each
/// node checks the next rendered length before formatting, so the rejected
/// expression is never materialized.
const MAX_FORMULA_SQL_BYTES: usize = 64 * 1024;

/// Render a validated formula over per-series aggregate columns `s{index}`.
///
/// Count-like series that omitted a bucket are zero. Numeric aggregates that
/// returned null stay null, and null propagates through `+ - *` and unary
/// signs. Division by zero or by null is null (`if(isNull(right) OR right = 0,
/// NULL, left / right)`), never infinity or a ClickHouse exception. Constants
/// are Float64 parameters, never spliced decimal text. An expression whose
/// rendered SQL would exceed [`MAX_FORMULA_SQL_BYTES`] is refused with
/// [`InsightError::FormulaTooLarge`].
pub(super) fn render(
    formula: &Formula,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    fn walk(
        formula: &Formula,
        parameters: &mut Vec<(String, Parameter)>,
    ) -> Result<String, InsightError> {
        match formula {
            Formula::Series(index) => Ok(format!("s{index}")),
            Formula::Number(literal) => {
                let value: f64 = literal.parse().expect("validated decimal literal");
                let parameter = bind(parameters, Parameter::Float64(value));
                Ok(format!("toFloat64({parameter})"))
            }
            Formula::Unary { op, expr } => {
                let inner = walk(expr, parameters)?;
                let length = inner
                    .len()
                    .checked_add(3)
                    .ok_or(InsightError::FormulaTooLarge)?;
                if length > MAX_FORMULA_SQL_BYTES {
                    return Err(InsightError::FormulaTooLarge);
                }
                Ok(format!("{op}({inner})"))
            }
            Formula::Binary { op, left, right } => {
                let left = walk(left, parameters)?;
                let right = walk(right, parameters)?;
                let length = if *op == '/' {
                    left.len()
                        .checked_add(
                            right
                                .len()
                                .checked_mul(3)
                                .ok_or(InsightError::FormulaTooLarge)?,
                        )
                        .and_then(|length| length.checked_add(36))
                } else {
                    left.len()
                        .checked_add(right.len())
                        .and_then(|length| length.checked_add(9))
                }
                .ok_or(InsightError::FormulaTooLarge)?;
                if length > MAX_FORMULA_SQL_BYTES {
                    return Err(InsightError::FormulaTooLarge);
                }
                Ok(if *op == '/' {
                    format!("if(isNull({right}) OR {right} = 0, NULL, ({left}) / ({right}))")
                } else {
                    format!("(({left}) {op} ({right}))")
                })
            }
        }
    }
    walk(formula, parameters)
}
