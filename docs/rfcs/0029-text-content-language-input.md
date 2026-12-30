<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# RFC-0029: Nullable language on TextContent input

- Status: Accepted
- Authors: StateKnot contributors
- Created: 2026-12-30
- Accepted: 2026-12-30 (source input schema only, subject to the merge gates below)
- Tracking: [#149](https://github.com/StateKnot/StateKnot/issues/149), [R1 C2/C4](../r1-contract-gap-ledger.zh-CN.md)
- Supersedes: None
- Superseded by: None

## Problem and scope

On [319c343](https://github.com/StateKnot/StateKnot/commit/319c34320598b3a5e7997073d982a0564f5a9017)
the Rust reader treats an omitted `TextContent.language` and an explicit
`null` as `None`. The generated input schema requires a string whenever
the key is present. A Tool using that schema rejects a document its typed
input can read. Individual null substitutions reproduced the mismatch in
eight inventory vectors and two enum vectors, including nested model responses.

## Decision and alternatives

Generate the input property from `Option<LanguageTag>` and the output
property from `LanguageTag`. Keep the property optional in both directions.
For example, this [input](../../fuzz/seeds/core_readers/TextContent-null-language)
decodes successfully. Re-encoding omits `language` and preserves the text
and security metadata. String tags still pass through the existing language
parser and case normalization.

Rejecting null in the reader would break previously readable data. Allowing
null in the output schema would describe a form the writer never produces.
Changing the shared tag type would also affect required tags.

## Operations, security and compatibility

Only the input schema changes, directly on `TextContent` and transitively on
19 other types. The [pin history](../../crates/stateknot-core/tests/fixtures/core-text-language-input-schemas-v1.json)
starts from the actual previous source. Existing immutable registries must
reject a new executable with the old input pin at startup. Assign the new
input a new URI and version and version the Tool. Keep the prior executable
and registry for admitted work and rollback. Never rewrite durable pins.

The change grants no authority. Text, source, trust, classification and
redaction requirements remain in effect. Malformed tags, duplicate keys
and unknown fields still fail. No Rust API, wire encoding, storage migration,
dependency, MSRV, credential or published package changes.

## Maintainer review

The maintainer self-review in [#250](https://github.com/StateKnot/StateKnot/pull/250)
accepts the existing reader behavior. A boolean, an empty string and
`en_US` still fail both schema validation and decoding. A null tag cannot
substitute for required metadata. The Tool test confirms that retaining the
old pin prevents startup and that the new pin admits the case once. The
operational cost is a new version for affected registrations. This decision
does not provide independent security review or approve a release.

## Validation and rollout

Check every present member in both closed corpora for raw duplicates,
omission and null. Exercise the actual reader before the offline input
validator, then check its output, round trips and canonical form. Preserve
the [minimal case](../../fuzz/seeds/core_readers/TextContent-null-language)
in seed replay. Compare all 315 profiles per direction. Only the language
property in the 20 named input documents may change. All other inputs,
all outputs and canonical wire digests must be identical.

Verify real typed dispatch and rejection of the previous pin before application
code runs. Require full workspace, cross-platform, PostgreSQL, protocol,
website, packaging and bounded fuzz gates on the candidate. This decision
covers the source schema only. RFC-0001 and release qualification remain separate.
