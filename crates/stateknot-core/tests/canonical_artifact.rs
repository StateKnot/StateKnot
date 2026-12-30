// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Cross-version compatibility fixtures for artifact and content-part wire values.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;
use stateknot_core::{
    ArtifactDescription, ArtifactName, ArtifactParents, ArtifactRef, ArtifactRepresentation,
    BoundedJson, CanonicalJson, ContentPart, Digest, JsonLimits, MediaType, RetentionClass,
    TextContent,
};

const FIXTURE_SCHEMA: &str = "https://stateknot.github.io/schema/test-fixture/core-artifact/1.0.0";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    schema: String,
    media_types: CanonicalTextFixtures,
    artifact_names: TextFixtures,
    artifact_descriptions: TextFixtures,
    retention_classes: TextFixtures,
    representations: ObjectFixtures,
    parents: CanonicalObjectFixtures,
    artifact_refs: ObjectFixtures,
    content_parts: ObjectFixtures,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CanonicalTextFixtures {
    valid: Vec<CanonicalText>,
    invalid: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CanonicalText {
    input: String,
    canonical: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextFixtures {
    valid: Vec<String>,
    invalid: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectFixtures {
    valid: Vec<Value>,
    invalid: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CanonicalObjectFixtures {
    valid: Vec<CanonicalObject>,
    invalid: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CanonicalObject {
    input: Value,
    canonical: Value,
}

fn load_fixture() -> Fixture {
    serde_json::from_str(include_str!("fixtures/core-artifact-v1.json"))
        .expect("canonical artifact fixture must be valid JSON")
}

#[test]
fn canonical_media_type_fixture_matches_runtime_contract() {
    let fixture = load_fixture();
    assert_eq!(fixture.schema, FIXTURE_SCHEMA);

    for expected in fixture.media_types.valid {
        let media_type = expected.input.parse::<MediaType>().unwrap();
        assert_eq!(media_type.as_str(), expected.canonical);
        assert_eq!(
            serde_json::to_value(media_type).unwrap(),
            Value::from(expected.canonical)
        );
    }

    for invalid in fixture.media_types.invalid {
        assert!(
            serde_json::from_value::<MediaType>(invalid.clone()).is_err(),
            "MediaType accepted {invalid}"
        );
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MediaTypeInputSchemas {
    schema: String,
    source_commit: String,
    changes: BTreeMap<String, SchemaChange>,
    artifact_input_document: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TextInputSchemas {
    schema: String,
    source_commit: String,
    changes: BTreeMap<String, SchemaChange>,
    text_input_document: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaChange {
    before: Digest,
    after: Digest,
}

#[test]
fn media_and_text_input_corrections_retain_prior_schemas_and_reviewed_pins() {
    let baseline: MediaTypeInputSchemas = serde_json::from_str(include_str!(
        "fixtures/core-media-type-input-schemas-v1.json"
    ))
    .unwrap();
    assert_eq!(
        baseline.schema,
        "https://stateknot.github.io/schema/test-fixture/core-media-type-input-schemas/1.0.0"
    );
    assert_eq!(
        baseline.source_commit,
        "c4967d0a57aacaae4e5ff8658c66810cba160203"
    );
    let inventory: Value =
        serde_json::from_str(include_str!("fixtures/core-public-type-inventory-v1.json")).unwrap();
    let text: TextInputSchemas = serde_json::from_str(include_str!(
        "fixtures/core-text-language-input-schemas-v1.json"
    ))
    .unwrap();
    assert_eq!(
        text.schema,
        "https://stateknot.github.io/schema/test-fixture/core-text-language-input-schemas/1.0.0"
    );
    assert_eq!(
        text.source_commit,
        "319c34320598b3a5e7997073d982a0564f5a9017"
    );
    // Nineteen enclosing types carry both corrections. Verify the intermediate
    // digest too, so a later correction cannot silently replace an earlier one.
    assert_eq!(baseline.changes.len(), 35);
    for (name, change) in &baseline.changes {
        assert_ne!(change.before, change.after, "{name}");
        if let Some(next) = text.changes.get(name) {
            assert_eq!(next.before, change.after, "{name}");
        } else {
            assert_eq!(
                inventory["types"][name]["schema_digest"],
                change.after.to_string()
            );
        }
    }
    assert_eq!(text.changes.len(), 20);
    for (name, change) in &text.changes {
        assert!(name == "TextContent" || baseline.changes.contains_key(name));
        assert_ne!(change.before, change.after, "{name}");
        assert_eq!(
            inventory["types"][name]["schema_digest"],
            change.after.to_string()
        );
    }
    let digest = |value: Value| {
        CanonicalJson::new(
            &BoundedJson::try_from_value_with_limits(value, JsonLimits::MAXIMUM).unwrap(),
        )
        .unwrap()
        .digest()
    };
    let expected = &baseline.changes["ArtifactRepresentation"];
    assert_eq!(digest(baseline.artifact_input_document), expected.before);
    assert_eq!(
        digest(serde_json::to_value(schemars::schema_for!(ArtifactRepresentation)).unwrap()),
        expected.after
    );
    let output = schemars::generate::SchemaSettings::draft2020_12()
        .for_serialize()
        .into_generator()
        .into_root_schema_for::<ArtifactRepresentation>();
    assert_eq!(
        digest(serde_json::to_value(output).unwrap()),
        expected.before
    );
    let expected = &text.changes["TextContent"];
    assert_eq!(digest(text.text_input_document), expected.before);
    assert_eq!(
        digest(serde_json::to_value(schemars::schema_for!(TextContent)).unwrap()),
        expected.after
    );
    let output = schemars::generate::SchemaSettings::draft2020_12()
        .for_serialize()
        .into_generator()
        .into_root_schema_for::<TextContent>();
    assert_eq!(
        digest(serde_json::to_value(output).unwrap()),
        expected.before
    );
}

#[test]
fn canonical_artifact_text_fixture_matches_runtime_contract() {
    let fixture = load_fixture();
    assert_eq!(fixture.schema, FIXTURE_SCHEMA);

    assert_text_fixture::<ArtifactName>(fixture.artifact_names, "ArtifactName");
    assert_text_fixture::<ArtifactDescription>(
        fixture.artifact_descriptions,
        "ArtifactDescription",
    );
    assert_text_fixture::<RetentionClass>(fixture.retention_classes, "RetentionClass");
}

#[test]
fn canonical_representation_fixture_matches_runtime_contract() {
    let fixture = load_fixture();
    assert_eq!(fixture.schema, FIXTURE_SCHEMA);

    assert_object_fixture::<ArtifactRepresentation>(fixture.representations, "representation");
}

#[test]
fn canonical_parents_fixture_matches_runtime_contract() {
    let fixture = load_fixture();
    assert_eq!(fixture.schema, FIXTURE_SCHEMA);

    for expected in fixture.parents.valid {
        let decoded = serde_json::from_value::<ArtifactParents>(expected.input).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected.canonical);
    }

    for invalid in fixture.parents.invalid {
        assert!(
            serde_json::from_value::<ArtifactParents>(invalid.clone()).is_err(),
            "ArtifactParents accepted {invalid}"
        );
    }
}

#[test]
fn canonical_artifact_reference_fixture_matches_runtime_contract() {
    let fixture = load_fixture();
    assert_eq!(fixture.schema, FIXTURE_SCHEMA);

    assert_object_fixture::<ArtifactRef>(fixture.artifact_refs, "ArtifactRef");
}

#[test]
fn canonical_content_part_fixture_matches_runtime_contract() {
    let fixture = load_fixture();
    assert_eq!(fixture.schema, FIXTURE_SCHEMA);

    assert_object_fixture::<ContentPart>(fixture.content_parts, "ContentPart");
}

fn assert_text_fixture<T>(fixture: TextFixtures, type_name: &str)
where
    T: for<'de> Deserialize<'de> + serde::Serialize,
{
    for expected in fixture.valid {
        let decoded = serde_json::from_value::<T>(Value::from(expected.clone())).unwrap();
        assert_eq!(
            serde_json::to_value(decoded).unwrap(),
            Value::from(expected)
        );
    }

    for invalid in fixture.invalid {
        assert!(
            serde_json::from_value::<T>(invalid.clone()).is_err(),
            "{type_name} accepted {invalid}"
        );
    }
}

fn assert_object_fixture<T>(fixture: ObjectFixtures, type_name: &str)
where
    T: for<'de> Deserialize<'de> + serde::Serialize,
{
    for expected in fixture.valid {
        let decoded = serde_json::from_value::<T>(expected.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    }

    for invalid in fixture.invalid {
        assert!(
            serde_json::from_value::<T>(invalid.clone()).is_err(),
            "{type_name} accepted {invalid}"
        );
    }
}
