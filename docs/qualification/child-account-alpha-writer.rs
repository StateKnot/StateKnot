// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

// Append only to src/child_run_budget_tests.rs in the unpacked alpha.1 crate.
// All constructors and helpers below belong to that published release.

#[test]
fn export_account_for_upgrade() {
    let (mut value, graph) = policy_fixture(true);
    with_fraction(&mut value, 2);
    let reserved = account(&value, &graph)
        .reserve(&value.intent().unwrap(), &graph, now())
        .unwrap();
    let usage = BudgetUsage::builder()
        .input_tokens(TokenCount::new(7))
        .fan_out(ExecutionCount::new(9))
        .known_costs(KnownCosts::try_new([Money::new("USD".parse().unwrap(), 11)]).unwrap())
        .build()
        .unwrap();
    let settled = reserved
        .settle(&value.key, settlement(&value, usage))
        .unwrap();
    for (name, snapshot) in [("reserved", reserved), ("settled", settled)] {
        let bytes = snapshot.canonical_bytes().unwrap();
        assert_eq!(
            serde_json::from_slice::<ChildRunBudgetAccount>(&bytes).unwrap(),
            snapshot
        );
        std::fs::write(format!("{name}.json"), bytes).unwrap();
    }
}
