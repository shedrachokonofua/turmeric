use crate::formula::Formula;

use super::{Parameter, bind};

/// Render a validated formula over per-series aggregate columns `s{index}`.
///
/// Count-like series that omitted a bucket are zero. Numeric aggregates that
/// returned null stay null, and null propagates through `+ - *` and unary
/// signs. Division by zero or by null is null (`if(isNull(right) OR right = 0,
/// NULL, left / right)`), never infinity or a ClickHouse exception. Constants
/// are Float64 parameters, never spliced decimal text.
pub(super) fn render(formula: &Formula, parameters: &mut Vec<(String, Parameter)>) -> String {
    fn walk(formula: &Formula, parameters: &mut Vec<(String, Parameter)>) -> String {
        match formula {
            Formula::Series(index) => format!("s{index}"),
            Formula::Number(literal) => {
                let value: f64 = literal.parse().expect("validated decimal literal");
                let parameter = bind(parameters, Parameter::Float64(value));
                format!("toFloat64({parameter})")
            }
            Formula::Unary { op, expr } => format!("{op}({})", walk(expr, parameters)),
            Formula::Binary { op, left, right } => {
                let left = walk(left, parameters);
                let right = walk(right, parameters);
                if *op == '/' {
                    format!("if(isNull({right}) OR {right} = 0, NULL, ({left}) / ({right}))")
                } else {
                    format!("(({left}) {op} ({right}))")
                }
            }
        }
    }
    walk(formula, parameters)
}
