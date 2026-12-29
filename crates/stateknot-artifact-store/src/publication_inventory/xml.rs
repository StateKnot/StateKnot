// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use crate::{ArtifactStoreError, ArtifactStoreErrorKind, error::classified};

use quick_xml::{
    Reader,
    escape::resolve_xml_entity,
    events::{BytesDecl, BytesRef, BytesStart, Event, attributes::Attributes},
};
use std::collections::HashSet;

use super::{MAX_PAGE_BYTES, PAGE_SIZE, valid_version_marker};
const MAX_XML_DEPTH: usize = 16;
const MAX_XML_EVENTS: usize = 16_384;

pub(super) struct ParsedPage {
    pub(super) versions: Vec<ParsedVersion>,
    pub(super) next: Option<(String, String)>,
}

pub(super) struct ParsedVersion {
    pub(super) version_id: String,
    pub(super) byte_length: u64,
}

pub(super) fn parse_versions(
    body: &[u8],
    bucket: &str,
    key: &str,
    previous: Option<(&str, &str)>,
) -> Result<ParsedPage, ArtifactStoreError> {
    let root = parse_xml(body, "ListVersionsResult")?;
    root.require_element_content()?;
    let marker_key = root.field("KeyMarker")?.unwrap_or_default();
    let marker_version = root.field("VersionIdMarker")?.unwrap_or_default();
    let expected = previous.unwrap_or_default();
    if root.required("Name")? != bucket
        || decode_key(root.required("Prefix")?)? != key
        || root.required("EncodingType")? != "url"
        || root.required("MaxKeys")?.parse::<usize>().ok() != Some(PAGE_SIZE)
        || root
            .field("Delimiter")?
            .is_some_and(|value| !value.is_empty())
        || root
            .children
            .iter()
            .any(|node| node.name == "CommonPrefixes")
        || decode_key(marker_key)? != expected.0
        || marker_version != expected.1
    {
        return Err(invalid());
    }

    let mut versions = Vec::new();
    let mut seen = HashSet::new();
    let mut entries = root
        .children
        .iter()
        .filter(|node| matches!(node.name.as_str(), "Version" | "DeleteMarker"))
        .peekable();
    let has_entries = entries.peek().is_some();
    for (index, entry) in entries.enumerate() {
        if index >= PAGE_SIZE {
            return Err(invalid());
        }
        entry.require_element_content()?;
        let entry_key = decode_key(entry.required("Key")?)?;
        if !entry_key.starts_with(key)
            || previous.is_some_and(|(prior, _)| entry_key.as_str() < prior)
        {
            return Err(invalid());
        }
        let version = entry.required("VersionId")?;
        if !valid_version_marker(version) {
            return Err(invalid());
        }
        if entry_key != key || entry.name == "DeleteMarker" {
            continue;
        }
        if version.eq_ignore_ascii_case("null") || !seen.insert(version) {
            return Err(invalid());
        }
        let size = entry.required("Size")?;
        if size.is_empty() || !size.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }
        versions.push(ParsedVersion {
            version_id: version.to_owned(),
            byte_length: size.parse().map_err(|_| invalid())?,
        });
    }

    let version = root.field("NextVersionIdMarker")?;
    let next_key = root.field("NextKeyMarker")?;
    let next = match root.required("IsTruncated")? {
        "false" if version.is_none() && next_key.is_none() => None,
        "true" if has_entries => {
            let next_key = decode_key(next_key.ok_or_else(invalid)?)?;
            let version = version.ok_or_else(invalid)?;
            if !next_key.starts_with(key)
                || !valid_version_marker(version)
                || previous.is_some_and(|(prior_key, prior_version)| {
                    next_key.as_str() < prior_key
                        || (next_key == prior_key && version == prior_version)
                })
            {
                return Err(invalid());
            }
            Some((next_key, version.to_owned()))
        }
        _ => return Err(invalid()),
    };
    Ok(ParsedPage { versions, next })
}

pub(super) fn no_such_version(
    body: &[u8],
    expected_key: &str,
    expected_version: &str,
) -> Result<bool, ArtifactStoreError> {
    let error = parse_xml(body, "Error")?;
    error.require_element_content()?;
    if error
        .field("VersionId")?
        .is_some_and(|version| version != expected_version)
        || error.field("Key")?.is_some_and(|key| key != expected_key)
    {
        return Err(invalid());
    }
    let code = error.required("Code")?;
    if code.is_empty() || !code.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return Err(invalid());
    }
    Ok(code == "NoSuchVersion")
}

fn decode_key(input: &str) -> Result<String, ArtifactStoreError> {
    let mut bytes = input.bytes();
    let mut decoded = Vec::new();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let high = bytes
                .next()
                .and_then(|value| char::from(value).to_digit(16));
            let low = bytes
                .next()
                .and_then(|value| char::from(value).to_digit(16));
            let (Some(high), Some(low)) = (high, low) else {
                return Err(invalid());
            };
            decoded.push(u8::try_from(high * 16 + low).map_err(|_| invalid())?);
        } else {
            decoded.push(byte);
        }
        if decoded.len() > 1024 {
            return Err(invalid());
        }
    }
    String::from_utf8(decoded).map_err(|_| invalid())
}

#[derive(Default)]
struct Node {
    name: String,
    text: String,
    children: Vec<Self>,
}

impl Node {
    fn field(&self, name: &str) -> Result<Option<&str>, ArtifactStoreError> {
        let mut matches = self.children.iter().filter(|node| node.name == name);
        let Some(node) = matches.next() else {
            return Ok(None);
        };
        if !node.children.is_empty() || matches.next().is_some() {
            return Err(invalid());
        }
        Ok(Some(&node.text))
    }

    fn required(&self, name: &str) -> Result<&str, ArtifactStoreError> {
        self.field(name)?.ok_or_else(invalid)
    }

    fn require_element_content(&self) -> Result<(), ArtifactStoreError> {
        if !self.text.bytes().all(xml_whitespace) {
            return Err(invalid());
        }
        Ok(())
    }
}

fn parse_xml(body: &[u8], expected: &str) -> Result<Node, ArtifactStoreError> {
    if body.len() > MAX_PAGE_BYTES {
        return Err(invalid());
    }
    let text = std::str::from_utf8(body).map_err(|_| invalid())?;
    if !text.chars().all(xml_character) {
        return Err(invalid());
    }

    let mut reader = Reader::from_str(text);
    reader.config_mut().check_comments = true;
    reader.config_mut().expand_empty_elements = true;
    let mut stack: Vec<Node> = Vec::new();
    let mut root = None;
    for index in 0..MAX_XML_EVENTS {
        match reader.read_event().map_err(|_| invalid())? {
            Event::Start(start) => {
                let name = element_name(&start, stack.is_empty())?;
                if stack.len() >= MAX_XML_DEPTH
                    || (stack.is_empty() && (root.is_some() || name != expected))
                {
                    return Err(invalid());
                }
                stack.push(Node {
                    name,
                    ..Node::default()
                });
            }
            Event::End(_) => {
                let node = stack.pop().ok_or_else(invalid)?;
                if let Some(parent) = stack.last_mut() {
                    parent.children.push(node);
                } else {
                    root = Some(node);
                }
            }
            Event::Text(text) => {
                let decoded = text.xml10_content().map_err(|_| invalid())?;
                if decoded.contains("]]>") {
                    return Err(invalid());
                }
                if let Some(parent) = stack.last_mut() {
                    parent.text.push_str(&decoded);
                } else if !decoded.bytes().all(xml_whitespace) {
                    return Err(invalid());
                }
            }
            Event::GeneralRef(reference) => {
                append_reference(&mut stack.last_mut().ok_or_else(invalid)?.text, &reference)?;
            }
            Event::Decl(declaration) if index == 0 => validate_declaration(&declaration)?,
            Event::Comment(_) => {}
            Event::Eof if stack.is_empty() => return root.ok_or_else(invalid),
            // S3's native records are UTF-8 element content. DTDs, custom
            // entities, processing instructions and CDATA are unnecessary.
            _ => return Err(invalid()),
        }
    }
    Err(invalid())
}

fn validate_declaration(declaration: &BytesDecl<'_>) -> Result<(), ArtifactStoreError> {
    let raw = std::str::from_utf8(declaration).map_err(|_| invalid())?;
    let mut attributes = Attributes::new(raw, "xml".len());
    let version = attributes
        .next()
        .ok_or_else(invalid)?
        .map_err(|_| invalid())?;
    if version.key.as_ref() != b"version" || version.value.as_ref() != b"1.0" {
        return Err(invalid());
    }
    let mut trailing = attributes.next().transpose().map_err(|_| invalid())?;
    if let Some(encoding) = trailing
        .as_ref()
        .filter(|attribute| attribute.key.as_ref() == b"encoding")
    {
        if !encoding.value.eq_ignore_ascii_case(b"utf-8") {
            return Err(invalid());
        }
        trailing = attributes.next().transpose().map_err(|_| invalid())?;
    }
    if trailing.is_some_and(|attribute| {
        attribute.key.as_ref() != b"standalone"
            || !matches!(attribute.value.as_ref(), b"yes" | b"no")
    }) || attributes.next().is_some()
    {
        return Err(invalid());
    }
    Ok(())
}

fn element_name(element: &BytesStart<'_>, root: bool) -> Result<String, ArtifactStoreError> {
    let name = element.name();
    let mut bytes = name.as_ref().iter().copied();
    if !bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err(invalid());
    }
    for attribute in element.attributes() {
        let attribute = attribute.map_err(|_| invalid())?;
        if !root
            || attribute.key.as_ref() != b"xmlns"
            || !matches!(
                attribute.value.as_ref(),
                b"http://s3.amazonaws.com/doc/2006-03-01"
                    | b"http://s3.amazonaws.com/doc/2006-03-01/"
            )
        {
            return Err(invalid());
        }
    }
    std::str::from_utf8(name.as_ref())
        .map(str::to_owned)
        .map_err(|_| invalid())
}

fn append_reference(text: &mut String, reference: &BytesRef<'_>) -> Result<(), ArtifactStoreError> {
    if let Some(character) = reference.resolve_char_ref().map_err(|_| invalid())? {
        if !xml_character(character) {
            return Err(invalid());
        }
        text.push(character);
    } else {
        let name = reference.decode().map_err(|_| invalid())?;
        text.push_str(resolve_xml_entity(&name).ok_or_else(invalid)?);
    }
    Ok(())
}

fn xml_character(character: char) -> bool {
    matches!(character, '\t' | '\n' | '\r' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
}

fn xml_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

fn invalid() -> ArtifactStoreError {
    classified(ArtifactStoreErrorKind::Integrity)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(contents: &str) -> String {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Name>test-bucket</Name><Prefix>scope%2Fkey</Prefix>\
             <EncodingType>url</EncodingType><MaxKeys>64</MaxKeys>\
             {contents}</ListVersionsResult>"
        )
    }

    fn version(key: &str, id: &str, size: &str) -> String {
        format!("<Version><Key>{key}</Key><VersionId>{id}</VersionId><Size>{size}</Size></Version>")
    }

    #[test]
    fn filters_neighbors_and_markers_while_preserving_opaque_version_ids() {
        let present = version("scope%2fkey", "v%2F&amp;v&#43;", "7");
        let neighbor = version("scope%2Fkey%2B%C3%A9", "null", "0");
        let body = page(&format!(
            "<KeyMarker/><VersionIdMarker/><IsTruncated>false</IsTruncated>\
             <DeleteMarker><Key>scope/key</Key><VersionId>null</VersionId></DeleteMarker>\
             {present}{neighbor}"
        ));
        let parsed = parse_versions(body.as_bytes(), "test-bucket", "scope/key", None).unwrap();
        assert_eq!(parsed.versions.len(), 1);
        assert_eq!(parsed.versions[0].version_id, "v%2F&v+");
        assert_eq!(parsed.versions[0].byte_length, 7);
        assert!(parsed.next.is_none());
    }

    #[test]
    fn accepts_both_native_namespaces_and_rejects_a_foreign_namespace() {
        let body = page("<IsTruncated>false</IsTruncated>");
        let without_slash = body.replace("2006-03-01/", "2006-03-01");
        let foreign = body.replace("s3.amazonaws.com", "example.com");
        assert!(parse_versions(body.as_bytes(), "test-bucket", "scope/key", None).is_ok());
        assert!(parse_versions(without_slash.as_bytes(), "test-bucket", "scope/key", None).is_ok());
        assert!(parse_versions(foreign.as_bytes(), "test-bucket", "scope/key", None).is_err());
    }

    #[test]
    fn binds_both_cursor_components_without_assuming_any_row_marks_completion() {
        let first = page(
            "<IsTruncated>true</IsTruncated><NextKeyMarker>scope%2Fkey%2B%C3%A9</NextKeyMarker>\
             <NextVersionIdMarker>null</NextVersionIdMarker>\
             <DeleteMarker><Key>scope/key</Key><VersionId>marker</VersionId></DeleteMarker>",
        );
        let parsed = parse_versions(first.as_bytes(), "test-bucket", "scope/key", None).unwrap();
        let (next_key, next_version) = parsed.next.unwrap();
        assert_eq!(next_key, "scope/key+é");
        assert_eq!(next_version, "null");
        let second = page(
            "<KeyMarker>scope%2Fkey%2B%C3%A9</KeyMarker><VersionIdMarker>null</VersionIdMarker>\
             <IsTruncated>true</IsTruncated><NextKeyMarker>scope%2Fkey%2B%C3%A9</NextKeyMarker>\
             <NextVersionIdMarker>another/opaque+/version</NextVersionIdMarker>\
             <DeleteMarker><Key>scope%2Fkey%2B%C3%A9</Key><VersionId>other</VersionId></DeleteMarker>",
        );
        let parsed = parse_versions(
            second.as_bytes(),
            "test-bucket",
            "scope/key",
            Some((&next_key, &next_version)),
        )
        .unwrap();
        assert_eq!(parsed.next.unwrap().1, "another/opaque+/version");
        for corrupt in [
            second.replace("another/opaque+/version", "null"),
            second.replace(
                "<NextKeyMarker>scope%2Fkey%2B%C3%A9",
                "<NextKeyMarker>scope%2Fkey",
            ),
            second.replace("<VersionIdMarker>null", "<VersionIdMarker>wrong"),
        ] {
            assert!(
                parse_versions(
                    corrupt.as_bytes(),
                    "test-bucket",
                    "scope/key",
                    Some((&next_key, &next_version)),
                )
                .is_err()
            );
        }
    }

    #[test]
    fn rejects_oversized_ambiguous_and_out_of_scope_inventory() {
        for records in [
            version("scope%2Fkey", "null", "1"),
            version("scope%2Fkey", "ok", "18446744073709551616"),
            version("elsewhere", "ok", "1"),
            version("scope/key%XY", "ok", "1"),
            version("scope/key", "duplicate", "1").repeat(2),
            "<Version><Key>scope/key</Key><VersionId>v</VersionId><Size>1</Size><Size>2</Size></Version>".to_owned(),
            (0..65).map(|id| version("scope/key", &id.to_string(), "1")).collect(),
            "<CommonPrefixes><Prefix>scope/key</Prefix></CommonPrefixes>".to_owned(),
            "<Delimiter>/</Delimiter>".to_owned(),
        ] {
            let body = page(&format!("<IsTruncated>false</IsTruncated>{records}"));
            assert!(parse_versions(body.as_bytes(), "test-bucket", "scope/key", None).is_err());
        }
        let truncated =
            page("<IsTruncated>true</IsTruncated><NextKeyMarker>scope/key</NextKeyMarker>");
        assert!(parse_versions(truncated.as_bytes(), "test-bucket", "scope/key", None).is_err());
        let excessive = page(&format!(
            "<IsTruncated>false</IsTruncated><!--{}-->",
            "x".repeat(MAX_PAGE_BYTES)
        ));
        assert!(parse_versions(excessive.as_bytes(), "test-bucket", "scope/key", None).is_err());
    }

    #[test]
    fn accepts_only_an_unambiguous_native_version_absence_code() {
        assert!(
            no_such_version(
                b"<Error><Code>NoSuchVersion</Code><Key>scope/key</Key><VersionId>v%2F&amp;</VersionId></Error>",
                "scope/key",
                "v%2F&",
            )
            .unwrap()
        );
        assert!(
            no_such_version(
                b"<?xml version='1.0' encoding='utf-8' standalone='no'?><Error><Code>NoSuchVersion</Code></Error>",
                "scope/key",
                "v"
            )
            .unwrap()
        );
        assert!(
            !no_such_version(b"<Error><Code>NoSuchKey</Code></Error>", "scope/key", "v").unwrap()
        );
        for body in [
            "<Error><Code>NoSuchVersion</Code><VersionId>wrong</VersionId></Error>",
            "<Error><Code>NoSuchVersion</Code><Key>scope/other</Key></Error>",
            "<Error><Code>NoSuchVersion</Code><Code>AccessDenied</Code></Error>",
            "<Error><Code>NoSuchVersion</Code></Error><Error/>",
            "<Outer><Error><Code>NoSuchVersion</Code></Error></Outer>",
            "<Error><Code>NoSuchVersion</Co></Error>",
            "<!DOCTYPE Error [<!ENTITY x 'NoSuchVersion'>]><Error><Code>&x;</Code></Error>",
            "<Error><Code>&custom;</Code></Error>",
            "<Error><Code>NoSuchVersion</Code><Message>&#x7;</Message></Error>",
            "<?xml version='1.0' encoding='UTF-8' version='1.1'?><Error><Code>NoSuchVersion</Code></Error>",
            "<?xml version='1.0' standalone='yes' encoding='UTF-8'?><Error><Code>NoSuchVersion</Code></Error>",
        ] {
            assert!(
                no_such_version(body.as_bytes(), "scope/key", "v").is_err(),
                "{body}"
            );
        }
        let deep = format!(
            "<Error><Code>NoSuchVersion</Code>{}{}</Error>",
            "<nested>".repeat(16),
            "</nested>".repeat(16)
        );
        assert!(no_such_version(deep.as_bytes(), "scope/key", "v").is_err());
    }
}
