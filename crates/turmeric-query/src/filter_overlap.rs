//! Proof that two ANDed property-filter lists cannot both hold for one
//! occurrence. [`disjoint`] returns `true` only when it can prove that. Any
//! shape it does not model reads as possibly overlapping, and the caller
//! rejects the funnel as Unsupported. Comparisons mirror the predicates in
//! `compile_properties.rs`: numbers compare as Float64, instants at whole
//! milliseconds (the predicate binds `timestamp_millis`), and text, booleans
//! and numbers never share a stored JSON type.
//! Presence: `is_not_set` is disjoint from every other filter on its key,
//! because every other predicate requires the value to be present. `is_set`
//! reads no value, so it is proven apart from nothing but `is_not_set`.

use chrono::DateTime;

use crate::{FilterOperator, FilterValue, PropertyFilter};

/// A filter value as its predicate compares it.
#[derive(Clone, Copy)]
enum Key<'a> {
    Text(&'a str),
    /// Milliseconds since the epoch. Exact as f64 because chrono's range keeps
    /// the magnitude below 2^53.
    Instant(f64),
    Number(f64),
    Bool(bool),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Number,
    Instant,
}

#[derive(Clone, Copy)]
struct Bound {
    value: f64,
    inclusive: bool,
}

/// The values one ordered comparison admits.
#[derive(Clone, Copy)]
struct Interval {
    kind: Kind,
    lower: Option<Bound>,
    upper: Option<Bound>,
}

/// One set of values a single comparison admits.
#[derive(Clone, Copy)]
enum Atom<'a> {
    Point(Key<'a>),
    Interval(Interval),
}

/// Whether no single occurrence can satisfy both lists. A list is a
/// conjunction, so one provably disjoint pair of filters is enough.
pub(crate) fn disjoint(left: &[PropertyFilter], right: &[PropertyFilter]) -> bool {
    left.iter()
        .any(|left| right.iter().any(|right| pair_disjoint(left, right)))
}

fn pair_disjoint(left: &PropertyFilter, right: &PropertyFilter) -> bool {
    if left.source != right.source || left.group_type != right.group_type || left.key != right.key {
        return false;
    }
    match (left.operator, right.operator) {
        (FilterOperator::IsNotSet, FilterOperator::IsNotSet) => false,
        // Every other operator requires the property to be present, `is_set`
        // included, and an absent property never satisfies it.
        (FilterOperator::IsNotSet, _) | (_, FilterOperator::IsNotSet) => true,
        // `is_set` has no atoms, so it proves disjointness from nothing but
        // `is_not_set` above.
        _ => match (atoms(left), atoms(right)) {
            (Some(a), Some(b)) => !a.iter().any(|x| b.iter().any(|y| may_overlap(x, y))),
            (Some(a), None) => {
                right.operator == FilterOperator::IsNot && covered(&a, &right.values)
            }
            (None, Some(b)) => left.operator == FilterOperator::IsNot && covered(&b, &left.values),
            (None, None) => false,
        },
    }
}

/// The atoms of an `is` or ordered comparison, one per value. `None` for
/// presence and other operators this proof does not model, for an empty
/// value list, and for values it cannot compare. An empty list is never a
/// proof: it would read as matching no value, so `is_set` would come out
/// disjoint from every filter.
fn atoms(filter: &PropertyFilter) -> Option<Vec<Atom<'_>>> {
    if filter.operator.is_presence() || filter.values.is_empty() {
        return None;
    }
    filter
        .values
        .iter()
        .map(|value| atom(filter.operator, value))
        .collect()
}

fn atom(operator: FilterOperator, value: &FilterValue) -> Option<Atom<'_>> {
    let key = key(value)?;
    let (kind, point) = match (operator, key) {
        (FilterOperator::Is, key) => return Some(Atom::Point(key)),
        (_, Key::Number(number)) => (Kind::Number, number),
        (_, Key::Instant(millis)) => (Kind::Instant, millis),
        // Ordered comparisons take numbers and instants only.
        _ => return None,
    };
    let bound = Bound {
        value: point,
        inclusive: matches!(operator, FilterOperator::Gte | FilterOperator::Lte),
    };
    let (lower, upper) = match operator {
        FilterOperator::Gt | FilterOperator::Gte => (Some(bound), None),
        FilterOperator::Lt | FilterOperator::Lte => (None, Some(bound)),
        _ => return None,
    };
    Some(Atom::Interval(Interval { kind, lower, upper }))
}

fn key(value: &FilterValue) -> Option<Key<'_>> {
    Some(match value {
        FilterValue::String(text) => Key::Text(text.as_str()),
        FilterValue::Number(number) => Key::Number(*number),
        FilterValue::Bool(flag) => Key::Bool(*flag),
        FilterValue::DateTime(text) => {
            Key::Instant(DateTime::parse_from_rfc3339(text).ok()?.timestamp_millis() as f64)
        }
    })
}

/// Whether two keys can be the same stored value. `Some(false)` is a proof
/// that they cannot; `None` means text and an instant, both JSON strings,
/// which this proof does not decide.
fn equal(left: Key, right: Key) -> Option<bool> {
    match (left, right) {
        (Key::Text(a), Key::Text(b)) => Some(a == b),
        (Key::Number(a), Key::Number(b)) | (Key::Instant(a), Key::Instant(b)) => Some(a == b),
        (Key::Bool(a), Key::Bool(b)) => Some(a == b),
        (Key::Text(_), Key::Instant(_)) | (Key::Instant(_), Key::Text(_)) => None,
        _ => Some(false),
    }
}

/// Whether one stored value can satisfy both atoms. `false` is a proof.
fn may_overlap(left: &Atom, right: &Atom) -> bool {
    match (left, right) {
        (Atom::Point(a), Atom::Point(b)) => equal(*a, *b) != Some(false),
        (Atom::Point(point), Atom::Interval(interval))
        | (Atom::Interval(interval), Atom::Point(point)) => within(*point, interval),
        (Atom::Interval(a), Atom::Interval(b)) => a.kind == b.kind && intersects(*a, *b),
    }
}

/// Whether a point can lie in an interval. Text may be an instant the
/// predicate parses, so it is undecided; other types never share the stored
/// type an interval requires.
fn within(point: Key, interval: &Interval) -> bool {
    let value = match (point, interval.kind) {
        (Key::Number(value), Kind::Number) | (Key::Instant(value), Kind::Instant) => value,
        (Key::Text(_), Kind::Instant) => return true,
        _ => return false,
    };
    interval.lower.is_none_or(|bound| {
        if bound.inclusive {
            value >= bound.value
        } else {
            value > bound.value
        }
    }) && interval.upper.is_none_or(|bound| {
        if bound.inclusive {
            value <= bound.value
        } else {
            value < bound.value
        }
    })
}

/// Whether two intervals of one kind share a value.
fn intersects(a: Interval, b: Interval) -> bool {
    match (
        tighter_lower(a.lower, b.lower),
        tighter_upper(a.upper, b.upper),
    ) {
        (Some(low), Some(high)) => {
            low.value < high.value || (low.value == high.value && low.inclusive && high.inclusive)
        }
        _ => true,
    }
}

/// The more restrictive lower bound: the larger value, exclusive on a tie.
fn tighter_lower(a: Option<Bound>, b: Option<Bound>) -> Option<Bound> {
    match (a, b) {
        (Some(a), Some(b)) => Some(
            if a.value > b.value || (a.value == b.value && !a.inclusive) {
                a
            } else {
                b
            },
        ),
        (bound, None) | (None, bound) => bound,
    }
}

/// The more restrictive upper bound: the smaller value, exclusive on a tie.
fn tighter_upper(a: Option<Bound>, b: Option<Bound>) -> Option<Bound> {
    match (a, b) {
        (Some(a), Some(b)) => Some(
            if a.value < b.value || (a.value == b.value && !a.inclusive) {
                a
            } else {
                b
            },
        ),
        (bound, None) | (None, bound) => bound,
    }
}

/// Whether every atom is an `is` value equal to one of `values`, so an
/// `is_not` over `values` excludes every value the atoms admit.
fn covered(atoms: &[Atom], values: &[FilterValue]) -> bool {
    atoms.iter().all(|atom| match atom {
        Atom::Point(point) => values
            .iter()
            .filter_map(key)
            .any(|value| equal(*point, value) == Some(true)),
        Atom::Interval(_) => false,
    })
}
