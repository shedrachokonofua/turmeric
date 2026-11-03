//! Read-time identity contracts shared by the workers and query compiler.

use crate::valid_project_id;

/// Compiler inputs are SQL expressions, not literals. Tenant execution must use
/// its project-filtered dictionary; the project identifier is validated here,
/// with the same rule as every other project-keyed layer.
pub fn resolution_sql(project: &str, distinct_id_sql: &str) -> anyhow::Result<String> {
    anyhow::ensure!(valid_project_id(project), "invalid project identifier");
    Ok(format!(
        "dictGetOrDefault('turmeric.person_identity_{project}', 'person_id', tuple({distinct_id_sql}), {distinct_id_sql})"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolution_sql_rejects_ids_every_other_layer_rejects() {
        assert_eq!(
            resolution_sql("dev", "distinct_id").expect("valid id"),
            "dictGetOrDefault('turmeric.person_identity_dev', 'person_id', tuple(distinct_id), distinct_id)"
        );
        for invalid in ["", "Has-Upper", "a.b", "a/b", &"a".repeat(65)] {
            assert!(
                resolution_sql(invalid, "distinct_id").is_err(),
                "{invalid:?}"
            );
        }
    }
}
