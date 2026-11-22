//! Bounded JSON Schema subset.
//!
//! A declared tool must be checkable, and its arguments must be checkable before a
//! call is recorded. Anything outside the subset is refused at declaration time
//! rather than silently ignored, so the model can never be handed a schema whose
//! arguments the runtime cannot validate.

use serde_json::Value;
use std::collections::BTreeSet;

const MAX_DEPTH: usize = 16;

const ANNOTATIONS: &[&str] = &[
    "$schema",
    "$id",
    "$comment",
    "title",
    "description",
    "default",
    "examples",
    "format",
    "readOnly",
    "writeOnly",
    "deprecated",
];

const KEYWORDS: &[&str] = &[
    "type",
    "properties",
    "required",
    "additionalProperties",
    "minProperties",
    "maxProperties",
    "items",
    "minItems",
    "maxItems",
    "minLength",
    "maxLength",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "enum",
    "const",
    "anyOf",
    "oneOf",
    "allOf",
];

/// Validate a tool's declared `parameters`.
pub fn validate_declaration(schema: &Value) -> Result<(), &'static str> {
    check_schema(schema, 0)
}

/// Validate one call's arguments against a previously validated declaration.
pub fn validate_arguments(schema: &Value, arguments: &Value) -> Result<(), &'static str> {
    check_value(schema, arguments, 0)
}

fn check_schema(schema: &Value, depth: usize) -> Result<(), &'static str> {
    if depth > MAX_DEPTH {
        return Err("tool schema is nested too deeply");
    }
    match schema {
        Value::Bool(_) => Ok(()),
        Value::Object(map) => {
            for key in map.keys() {
                if !KEYWORDS.contains(&key.as_str()) && !ANNOTATIONS.contains(&key.as_str()) {
                    return Err("unsupported tool schema keyword");
                }
            }
            if let Some(kind) = map.get("type") {
                check_type_keyword(kind)?;
            }
            if let Some(properties) = map.get("properties") {
                let properties = properties
                    .as_object()
                    .ok_or("tool schema properties must be an object")?;
                for (name, subschema) in properties {
                    if name.is_empty() {
                        return Err("tool schema property name is empty");
                    }
                    check_schema(subschema, depth + 1)?;
                }
            }
            if let Some(required) = map.get("required") {
                let required = required
                    .as_array()
                    .ok_or("tool schema required must be an array")?;
                let mut names = BTreeSet::new();
                for name in required {
                    let name = name
                        .as_str()
                        .ok_or("tool schema required entries must be strings")?;
                    if !names.insert(name) {
                        return Err("tool schema required entries must be unique");
                    }
                }
            }
            if let Some(additional) = map.get("additionalProperties") {
                if !additional.is_boolean() {
                    check_schema(additional, depth + 1)?;
                }
            }
            if let Some(items) = map.get("items") {
                if items.is_array() {
                    return Err("tool schema tuple items are unsupported");
                }
                check_schema(items, depth + 1)?;
            }
            for key in [
                "minProperties",
                "maxProperties",
                "minItems",
                "maxItems",
                "minLength",
                "maxLength",
            ] {
                if map.get(key).is_some_and(|value| value.as_u64().is_none()) {
                    return Err("tool schema bound must be a non-negative integer");
                }
            }
            for key in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
                if map.get(key).is_some_and(|value| !value.is_number()) {
                    return Err("tool schema bound must be a number");
                }
            }
            if let Some(values) = map.get("enum") {
                let empty = values.as_array().is_none_or(|values| values.is_empty());
                if empty {
                    return Err("tool schema enum must be a non-empty array");
                }
            }
            for key in ["anyOf", "oneOf", "allOf"] {
                if let Some(subschemas) = map.get(key) {
                    let subschemas = subschemas
                        .as_array()
                        .ok_or("tool schema composition must be an array")?;
                    if subschemas.is_empty() {
                        return Err("tool schema composition must not be empty");
                    }
                    for subschema in subschemas {
                        check_schema(subschema, depth + 1)?;
                    }
                }
            }
            Ok(())
        }
        _ => Err("tool schema must be an object or boolean"),
    }
}

fn check_type_keyword(kind: &Value) -> Result<(), &'static str> {
    match kind {
        Value::String(name) => valid_type(name),
        Value::Array(names) => {
            if names.is_empty() {
                return Err("tool schema type list is empty");
            }
            for name in names {
                valid_type(
                    name.as_str()
                        .ok_or("tool schema type entries must be strings")?,
                )?;
            }
            Ok(())
        }
        _ => Err("tool schema type must be a string or array"),
    }
}

fn valid_type(name: &str) -> Result<(), &'static str> {
    if matches!(
        name,
        "object" | "array" | "string" | "number" | "integer" | "boolean" | "null"
    ) {
        Ok(())
    } else {
        Err("unsupported tool schema type")
    }
}

fn check_value(schema: &Value, value: &Value, depth: usize) -> Result<(), &'static str> {
    if depth > MAX_DEPTH {
        return Err("arguments are nested too deeply");
    }
    let map = match schema {
        Value::Bool(true) => return Ok(()),
        Value::Bool(false) => return Err("value is not allowed"),
        Value::Object(map) => map,
        _ => return Err("tool schema must be an object or boolean"),
    };

    if let Some(kind) = map.get("type") {
        matches_type(kind, value)?;
    }
    if let Some(constant) = map.get("const") {
        if constant != value {
            return Err("value does not match const");
        }
    }
    if let Some(values) = map.get("enum") {
        let allowed = values
            .as_array()
            .is_some_and(|values| values.iter().any(|candidate| candidate == value));
        if !allowed {
            return Err("value is not in enum");
        }
    }
    if let Some(branches) = map.get("allOf").and_then(Value::as_array) {
        for branch in branches {
            check_value(branch, value, depth + 1)?;
        }
    }
    if let Some(branches) = map.get("anyOf").and_then(Value::as_array) {
        if !branches
            .iter()
            .any(|branch| check_value(branch, value, depth + 1).is_ok())
        {
            return Err("value matches no anyOf branch");
        }
    }
    if let Some(branches) = map.get("oneOf").and_then(Value::as_array) {
        let matches = branches
            .iter()
            .filter(|branch| check_value(branch, value, depth + 1).is_ok())
            .count();
        if matches != 1 {
            return Err("value must match exactly one oneOf branch");
        }
    }

    if let Some(object) = value.as_object() {
        if let Some(required) = map.get("required").and_then(Value::as_array) {
            for name in required {
                let name = name.as_str().ok_or("malformed schema")?;
                if !object.contains_key(name) {
                    return Err("required property is missing");
                }
            }
        }
        let properties = map.get("properties").and_then(Value::as_object);
        if let Some(properties) = properties {
            for (name, subschema) in properties {
                if let Some(property) = object.get(name) {
                    check_value(subschema, property, depth + 1)?;
                }
            }
        }
        let additional = map.get("additionalProperties");
        let known = |name: &str| {
            properties
                .map(|properties| properties.contains_key(name))
                .unwrap_or(false)
        };
        for (name, property) in object {
            if known(name) {
                continue;
            }
            match additional {
                Some(Value::Bool(false)) => return Err("additional property is not allowed"),
                Some(subschema) if !subschema.is_boolean() => {
                    check_value(subschema, property, depth + 1)?
                }
                _ => {}
            }
        }
        if let Some(max) = map.get("maxProperties").and_then(Value::as_u64) {
            if object.len() as u64 > max {
                return Err("too many properties");
            }
        }
        if let Some(min) = map.get("minProperties").and_then(Value::as_u64) {
            if (object.len() as u64) < min {
                return Err("too few properties");
            }
        }
    }

    if let Some(array) = value.as_array() {
        if let Some(items) = map.get("items") {
            for item in array {
                check_value(items, item, depth + 1)?;
            }
        }
        if let Some(max) = map.get("maxItems").and_then(Value::as_u64) {
            if array.len() as u64 > max {
                return Err("too many items");
            }
        }
        if let Some(min) = map.get("minItems").and_then(Value::as_u64) {
            if (array.len() as u64) < min {
                return Err("too few items");
            }
        }
    }

    if let Some(text) = value.as_str() {
        let chars = text.chars().count() as u64;
        if let Some(max) = map.get("maxLength").and_then(Value::as_u64) {
            if chars > max {
                return Err("string is too long");
            }
        }
        if let Some(min) = map.get("minLength").and_then(Value::as_u64) {
            if chars < min {
                return Err("string is too short");
            }
        }
    }

    if let Some(number) = value.as_f64() {
        if let Some(min) = map.get("minimum").and_then(Value::as_f64) {
            if number < min {
                return Err("number is below minimum");
            }
        }
        if let Some(max) = map.get("maximum").and_then(Value::as_f64) {
            if number > max {
                return Err("number is above maximum");
            }
        }
        if let Some(min) = map.get("exclusiveMinimum").and_then(Value::as_f64) {
            if number <= min {
                return Err("number is not above exclusiveMinimum");
            }
        }
        if let Some(max) = map.get("exclusiveMaximum").and_then(Value::as_f64) {
            if number >= max {
                return Err("number is not below exclusiveMaximum");
            }
        }
    }

    Ok(())
}

fn matches_type(kind: &Value, value: &Value) -> Result<(), &'static str> {
    let matches_one = |name: &str| match name {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "number" => value.is_number(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    };
    match kind {
        Value::String(name) => {
            if matches_one(name) {
                Ok(())
            } else {
                Err("value has the wrong type")
            }
        }
        Value::Array(names) => {
            for name in names {
                if let Some(name) = name.as_str() {
                    if matches_one(name) {
                        return Ok(());
                    }
                }
            }
            Err("value has the wrong type")
        }
        _ => Err("malformed schema"),
    }
}
