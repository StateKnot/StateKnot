// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Read records emitted by the published 0.1.0-alpha.1 writer before and after
//! settling a failed child. See docs/core-contract-examples.md for provenance.

use serde_json::{Value, from_value, json};
use stateknot_core::{
    AgentAdmission, BudgetEvaluationError, BudgetUsage, ChildRunBudgetAccount, ChildRunBudgetError,
    CompiledGraph, CumulativeBudgetReservationError, Digest, ExecutionCount, JournalHead,
    JournalSequence, KnownCosts, Money, TokenCount,
};

fn settled_wire() -> Value {
    let mut fixture: Value =
        serde_json::from_str(include_str!("fixtures/core-child-account-alpha-v1.json")).unwrap();
    fixture["settled"].take()
}

fn restore(wire: &Value, historical_sha256: &str) -> ChildRunBudgetAccount {
    let bytes = serde_json_canonicalizer::to_vec(wire).unwrap();
    assert_eq!(Digest::sha256(&bytes).to_string(), historical_sha256);
    let account: ChildRunBudgetAccount = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(account.canonical_bytes().unwrap(), bytes);
    account
}

#[test]
fn upgrade_on_either_side_of_settlement_charges_the_failed_child_once() {
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/core-admission-transcript-wires-v1.json"
    ))
    .unwrap();
    let child = &fixture["children"];
    let parent: AgentAdmission = from_value(child["parent"].clone()).unwrap();
    let graph: CompiledGraph = from_value(child["graph"].clone()).unwrap();
    // The published reservation matches the existing vector byte for byte.
    let reserved = restore(
        &child["accounts"][1],
        "sha256:76292eafd8bc4f16f9a2dbd47e8266f463a3e70848bdbf6aa9ae3bba42d7a020",
    );
    let settled = restore(
        &settled_wire(),
        "sha256:cfaeb5f2e9cbd968c9bcb24165d3ee7016bdf2d2cfc86a0abb10d0f7e37e47c2",
    );
    reserved.validate_for(&parent, &graph).unwrap();
    settled.validate_for(&parent, &graph).unwrap();
    assert_eq!(reserved.accounted_usage().unwrap(), BudgetUsage::zero());
    let [entry] = settled.children() else {
        panic!("the published account owns exactly one child");
    };
    let evidence = entry.settlement().unwrap();
    assert_eq!(evidence.usage().fan_out(), ExecutionCount::new(9));
    let usd = "USD".parse().unwrap();
    let expected = BudgetUsage::builder()
        .input_tokens(TokenCount::new(7))
        .known_costs(KnownCosts::try_new([Money::new(usd, 11)]).unwrap())
        .build()
        .unwrap();
    for restored in [&reserved, &settled] {
        let result = restored.settle(entry.key(), evidence.clone()).unwrap();
        assert_eq!(result, settled);
        assert_eq!(result.direct_usage(), &BudgetUsage::zero());
        assert_eq!(result.delegated_usage().unwrap(), expected);
        assert_eq!(result.accounted_usage().unwrap(), expected);
    }

    // A different terminal receipt for the same reservation cannot erase the charge.
    let zero = from_value(child["accounts"][2]["children"][0]["settlement"].clone()).unwrap();
    assert_eq!(
        settled.settle(entry.key(), zero),
        Err(ChildRunBudgetError::SettlementConflict)
    );
}

#[test]
fn a_new_parent_observation_preserves_the_historical_charge_at_the_ceiling() {
    let settled: ChildRunBudgetAccount = from_value(settled_wire()).unwrap();
    let previous = settled.direct_head();
    let now = "2030-01-01T00:00:03.000000Z".parse().unwrap();
    let head = JournalHead::new(
        previous.tenant_id().clone(),
        previous.run_id(),
        JournalSequence::new(11).unwrap(),
        "01912345-6789-7abc-8def-0123456789a6".parse().unwrap(),
        now,
        Digest::sha256("post-upgrade direct usage"),
    );
    let usd = "USD".parse().unwrap();
    for amount in [999_988, 999_989, 999_990] {
        let direct = BudgetUsage::builder()
            .known_costs(KnownCosts::try_new([Money::new(usd, amount)]).unwrap())
            .build()
            .unwrap();
        let updated = settled
            .observe_direct(head.clone(), direct.clone())
            .unwrap();
        let bytes = updated.canonical_bytes().unwrap();
        let restored: ChildRunBudgetAccount = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            restored.observe_direct(head.clone(), direct).unwrap(),
            updated
        );
        let total = Money::new(usd, amount + 11);
        assert_eq!(
            restored.accounted_usage().unwrap().known_costs().get(usd),
            Some(total)
        );
        if amount <= 999_989 {
            let remaining = restored.remaining(now).unwrap();
            assert_eq!(
                remaining.costs().get(usd),
                Some(Money::new(usd, 999_989 - amount))
            );
        } else {
            assert_eq!(
                restored.remaining(now),
                Err(ChildRunBudgetError::Reservation(
                    CumulativeBudgetReservationError::Capacity(
                        BudgetEvaluationError::CostLimitExceeded {
                            limit: Money::new(usd, 1_000_000),
                            actual: total,
                        }
                    )
                ))
            );
        }
    }
}

#[test]
fn upgrade_distinguishes_an_unsupported_version_from_corrupt_usage() {
    let mut future = settled_wire();
    future["version"] = json!(2);
    let mut corrupt = settled_wire();
    corrupt["children"][0]["settlement"]["usage"]["input_tokens"] = json!("8");
    for (wire, expected) in [
        (future, ChildRunBudgetError::UnsupportedVersion),
        (corrupt, ChildRunBudgetError::DigestMismatch),
    ] {
        let error = from_value::<ChildRunBudgetAccount>(wire).unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
    }
}
