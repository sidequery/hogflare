use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;

use super::{
    coerce_bool, coerce_number, default_target, FeatureFlagCondition, FeatureFlagDefinition,
    FeatureFlagStore, FeatureFlagVariant, PropertyFilter, Target, Value,
};
use crate::groups::GroupTypeMap;

impl FeatureFlagStore {
    pub(crate) fn local_definitions(&self, project_groups: &GroupTypeMap) -> Value {
        let raw_flags = self
            .configuration
            .as_array()
            .or_else(|| self.configuration["flags"].as_array());
        let definitions: Vec<_> = raw_flags
            .into_iter()
            .flatten()
            .zip(&self.flags)
            .map(|(raw, flag)| (flag, local_rules(flag, raw)))
            .collect();

        let group_names = definitions
            .iter()
            .filter_map(|(_, rules)| rules.as_ref()?.group.clone())
            .collect::<BTreeSet<_>>();
        let mut group_mapping = BTreeMap::new();
        for (index, group) in project_groups.types().iter().enumerate() {
            if let Some(group) = group
                .as_deref()
                .filter(|group| group_names.contains(*group))
            {
                group_mapping
                    .entry(group.to_owned())
                    .or_insert(index as i64);
            }
        }
        if let Some(configured_groups) = self.configuration["group_type_mapping"].as_object() {
            for (key, value) in configured_groups {
                let by_index = key.parse::<i64>().ok().zip(value.as_str());
                let by_name = value.as_i64().or_else(|| value.as_str()?.parse().ok());
                let Some((index, name)) =
                    by_index.or_else(|| by_name.map(|index| (index, key.as_str())))
                else {
                    continue;
                };
                if index >= 0
                    && group_names.contains(name)
                    && !group_mapping.values().any(|i| *i == index)
                {
                    group_mapping.entry(name.to_owned()).or_insert(index);
                }
            }
        }
        // A Hogflare-style definition can refer to a group by name without a
        // warehouse index. The SDK only uses this index to look up that name.
        let mut available_indices =
            (0..).filter(|index| !group_mapping.values().any(|i| i == index));
        let remaining: Vec<_> = group_names
            .into_iter()
            .filter(|group| !group_mapping.contains_key(group))
            .zip(&mut available_indices)
            .collect();
        group_mapping.extend(remaining);

        let flags: Vec<_> = definitions
            .into_iter()
            .map(|(flag, rules)| {
                let mut definition = json!({
                    "id": flag.id.unwrap_or_default(),
                    "key": flag.key,
                    "active": flag.active,
                });
                if let Some(version) = flag.version {
                    definition["version"] = json!(version);
                }
                definition["filters"] = match rules {
                    Some(rules) => {
                        let group_index = rules.group.as_deref().map(|group| group_mapping[group]);
                        rules.into_filters(flag, group_index)
                    }
                    None if flag.active => {
                        // SDKs use this marker to declare local evaluation
                        // inconclusive, including when evaluating all flags.
                        // Returning no definition can silently omit the flag.
                        definition["ensure_experience_continuity"] = json!(true);
                        json!({"groups": []})
                    }
                    None => json!({"groups": []}),
                };
                definition
            })
            .collect();
        let group_mapping: BTreeMap<_, _> = group_mapping
            .into_iter()
            .map(|(group, index)| (index.to_string(), group))
            .collect();
        json!({
            "flags": flags,
            "group_type_mapping": group_mapping,
            "cohorts": {},
            "property_matching_version": 2,
        })
    }
}

struct LocalRules<'a> {
    group: Option<String>,
    conditions: Vec<&'a FeatureFlagCondition>,
}

impl LocalRules<'_> {
    fn into_filters(self, flag: &FeatureFlagDefinition, group_index: Option<i64>) -> Value {
        let mut conditions = Vec::new();
        if flag.conditions.is_empty() {
            if flag.rollout_percentage != Some(0.0) {
                conditions.push(json!({
                    "properties": [],
                    "rollout_percentage": flag.rollout_percentage,
                }));
            }
        } else {
            for condition in self.conditions {
                let properties: Vec<_> = condition
                    .properties
                    .iter()
                    .map(|filter| {
                        json!({
                            "type": if group_index.is_some() { "group" } else { "person" },
                            "key": filter.key,
                            "operator": local_operator(filter),
                            "value": filter.value,
                        })
                    })
                    .collect();
                conditions.push(json!({
                    "properties": properties,
                    "rollout_percentage": condition.rollout_percentage.or(flag.rollout_percentage),
                    "variant": condition.variant,
                }));
            }
        }

        let mut payloads = flag.variant_payloads.clone();
        payloads.remove("true");
        payloads.remove("false");
        for variant in &flag.variants {
            if let Some(payload) = &variant.payload {
                payloads.insert(variant.key.clone(), payload.clone());
            }
        }
        if let Some(payload) = &flag.payload {
            payloads.insert("true".to_owned(), payload.clone());
        }
        let payloads: BTreeMap<_, _> = payloads
            .into_iter()
            .map(|(key, value)| (key, value.to_string()))
            .collect();
        let variants: Vec<_> = flag
            .variants
            .iter()
            .map(|variant| {
                json!({
                    "key": variant.key,
                    "rollout_percentage": variant.rollout_percentage,
                })
            })
            .collect();
        json!({
            "groups": conditions,
            "aggregation_group_type_index": group_index,
            "multivariate": if variants.is_empty() { Value::Null } else { json!({"variants": variants}) },
            "payloads": payloads,
        })
    }
}

fn local_rules<'a>(flag: &'a FeatureFlagDefinition, raw: &Value) -> Option<LocalRules<'a>> {
    if !flag.active
        || flag.early_exit
        || flag.salt.as_ref().is_some_and(|salt| !salt.is_empty())
        || flag
            .evaluation_environments
            .as_ref()
            .is_some_and(|tags| !tags.is_empty())
        || ["evaluation_contexts", "evaluation_tags"]
            .into_iter()
            .any(|field| raw[field].as_array().is_some_and(|tags| !tags.is_empty()))
        || raw["ensure_experience_continuity"]
            .as_bool()
            .unwrap_or(false)
        || raw["is_remote_configuration"].as_bool().unwrap_or(false)
        || raw["bucketing_identifier"]
            .as_str()
            .is_some_and(|id| id != "distinct_id")
        || raw["filters"].as_object().is_some_and(|filters| {
            filters.iter().any(|(key, value)| {
                !value.is_null()
                    && !matches!(
                        key.as_str(),
                        "groups"
                            | "early_exit"
                            | "multivariate"
                            | "payloads"
                            | "aggregation_group_type_index"
                    )
            })
        })
        || raw["filters"]["multivariate"]
            .as_object()
            .is_some_and(|multivariate| multivariate.keys().any(|key| key != "variants"))
        || !valid_rollout(flag.rollout_percentage)
        || !valid_variants(&flag.variants)
    {
        return None;
    }

    let conditions: Vec<_> = flag
        .conditions
        .iter()
        .filter(|condition| condition.rollout_percentage.or(flag.rollout_percentage) != Some(0.0))
        .collect();
    let target = conditions
        .first()
        .map(|condition| condition.target.clone())
        .unwrap_or_else(|| default_target(flag));
    let group = match &target {
        Target::Person => None,
        Target::Group(group) => Some(group.clone()),
        Target::GroupIndex(_) | Target::Inherit => return None,
    };
    for (index, condition) in conditions.iter().enumerate() {
        if condition.target != target
            || !valid_rollout(condition.rollout_percentage)
            || !condition.variants.is_empty()
            || condition
                .variant
                .as_ref()
                .is_some_and(|key| !flag.variants.iter().any(|variant| &variant.key == key))
            || condition
                .properties
                .iter()
                .any(|filter| !local_property(filter, group.as_deref()))
        {
            return None;
        }
        // An SDK can use a later match after an earlier rule had a missing
        // property. Only allow that shortcut when the value would be the same
        // if the missing property were available from the live store.
        if !condition.properties.is_empty()
            && conditions[index + 1..]
                .iter()
                .any(|later| later.variant != condition.variant)
        {
            return None;
        }
    }
    Some(LocalRules { group, conditions })
}

fn local_property(filter: &PropertyFilter, group: Option<&str>) -> bool {
    match (filter.property_type.as_deref(), group) {
        (None | Some("person"), _) | (Some("group"), Some(_)) => {}
        _ => return false,
    }
    if filter
        .group_type
        .as_deref()
        .is_some_and(|name| Some(name) != group)
    {
        return false;
    }
    // Expected string values with Hogflare-specific numeric/boolean coercions
    // (e.g. "1" also matches true) cannot be passed through as SDK equality.
    let literal = |value: &Value| {
        value.is_string() && coerce_bool(value).is_none() && coerce_number(value).is_none()
    };
    match filter.operator.as_deref() {
        None | Some("eq" | "exact" | "is") => {
            literal(&filter.value)
                || filter
                    .value
                    .as_array()
                    .is_some_and(|values| !values.is_empty() && values.iter().all(literal))
        }
        Some("in") => filter
            .value
            .as_array()
            .is_some_and(|values| !values.is_empty() && values.iter().all(literal)),
        Some("is_set") => true,
        _ => false,
    }
}

fn local_operator(filter: &PropertyFilter) -> &str {
    match filter.operator.as_deref() {
        None | Some("eq" | "is" | "in") => "exact",
        Some(operator) => operator,
    }
}

fn valid_rollout(percentage: Option<f64>) -> bool {
    percentage.is_none_or(|percentage| (0.0..=100.0).contains(&percentage))
}

fn valid_variants(variants: &[FeatureFlagVariant]) -> bool {
    let mut keys = BTreeSet::new();
    variants.iter().all(|variant| {
        !variant.key.is_empty()
            && variant.key != "true"
            && variant.key != "false"
            && keys.insert(&variant.key)
            && valid_rollout(Some(variant.rollout_percentage))
    })
}
