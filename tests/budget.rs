//! The owner budget (ADR-1689): at most 10 live blocks and 16,384 capped bytes
//! for one `(level, owner_key, project_key)`, held by `block_owner` under the
//! lock order of the plan's "Transactions and lock order".

mod support;

use std::sync::Arc;

use support::*;
use tonic::Code;

#[tokio::test]
async fn an_eleventh_block_is_resource_exhausted() {
    let w = World::fresh("block_db_budget_count").await;
    for n in 0..10 {
        w.create(s1(), &format!("b{n}"), 1, "").await;
    }
    let err = w
        .try_create(create_req(s1(), "b10", 1, ""))
        .await
        .expect_err("the eleventh");
    assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
    assert!(
        err.message().starts_with("BLOCK_BUDGET: 10 blocks"),
        "{}",
        err.message()
    );
    assert_eq!(w.live_count(USER, U1, P_A).await, 10, "no row is added");
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((10, 10)));

    // The budget is per project: acme/b is another owner key.
    w.create(s1_in(P_B), "b10", 1, "").await;
}

#[tokio::test]
async fn capped_bytes_over_16384_are_resource_exhausted() {
    let w = World::fresh("block_db_budget_bytes").await;
    w.create(s1(), "one", 8192, "").await;
    w.create(s1(), "two", 8192, "").await;
    let err = w
        .try_create(create_req(s1(), "three", 1, ""))
        .await
        .expect_err("over 16384 bytes");
    assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
    assert!(
        err.message().contains("16384 of 16384 bytes"),
        "{}",
        err.message()
    );
    assert!(err.message().starts_with("BLOCK_BUDGET: 2 blocks"));
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((2, 16384)));
}

/// Nine blocks and four racers for the tenth: exactly one wins, and the count
/// equals the live rows. The pool is as wide as the racers, so a create that
/// takes a second connection would stall (task-db `tests/concurrency.rs`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_racers_for_the_last_slot_one_wins() {
    const RACERS: u32 = 4;
    let w = Arc::new(World::with_pool_size("block_db_budget_race", RACERS).await);
    for n in 0..9 {
        w.create(s1(), &format!("b{n}"), 1, "").await;
    }
    w.count_attempts().await;
    let gate = Arc::new(tokio::sync::Barrier::new(RACERS as usize));
    let racers: Vec<_> = (0..RACERS)
        .map(|n| {
            let w = Arc::clone(&w);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                gate.wait().await;
                w.try_create(create_req(s1(), &format!("racer{n}"), 1, ""))
                    .await
            })
        })
        .collect();
    let mut won = 0;
    let mut exhausted = 0;
    for racer in racers {
        match racer.await.expect("join") {
            Ok(_) => won += 1,
            Err(e) if e.code() == Code::ResourceExhausted => exhausted += 1,
            Err(e) => panic!("a racer answered {e:?}"),
        }
    }
    assert_eq!((won, exhausted), (1, 3));
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((10, 10)));
    assert_eq!(w.live_count(USER, U1, P_A).await, 10);
    // B4: with the 1213 retry in place, a retried deadlock would also pass
    // the counts above. Each racer made exactly one attempt.
    assert_one_attempt_each(&w, RACERS as i64).await;
}

/// Every keyed call the seam logged made exactly one attempt.
async fn assert_one_attempt_each(w: &World, calls: i64) {
    let attempts = w.attempts().await;
    assert_eq!(attempts.len() as i64, calls, "{attempts:?}");
    assert!(attempts.iter().all(|(_, n)| *n == 1), "{attempts:?}");
}

/// A fresh owner per round: four racers create its `block_owner` row at once,
/// and all four succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_racers_on_a_new_owner_all_succeed() {
    const RACERS: u32 = 4;
    let w = Arc::new(World::with_pool_size("block_db_budget_new_owner", RACERS).await);
    w.count_attempts().await;
    for round in 0..6 {
        let user = format!("u3-{round}");
        assert_eq!(w.owner_row(USER, &user, P_A).await, None);
        let gate = Arc::new(tokio::sync::Barrier::new(RACERS as usize));
        let racers: Vec<_> = (0..RACERS)
            .map(|n| {
                let w = Arc::clone(&w);
                let gate = Arc::clone(&gate);
                let scope = scope_of(&user, P_A, &["t1"]);
                tokio::spawn(async move {
                    gate.wait().await;
                    w.try_create(create_req(scope, &format!("n{n}"), 1, ""))
                        .await
                })
            })
            .collect();
        for racer in racers {
            racer
                .await
                .expect("join")
                .unwrap_or_else(|e| panic!("round {round}: a racer answered {e:?}"));
        }
        assert_eq!(
            w.owner_row(USER, &user, P_A).await,
            Some((4, 4)),
            "round {round}"
        );
    }
    assert_one_attempt_each(&w, 6 * RACERS as i64).await;
}

/// Criterion 4: an owner at 16,384 capped bytes cannot raise a cap by 1.
/// Neither the block nor `block_owner` changes.
#[tokio::test]
async fn a_cap_raise_over_16384_is_resource_exhausted() {
    let w = World::fresh("block_db_budget_cap_raise").await;
    w.create(s1(), "one", 8192, "").await;
    w.create(s1(), "two", 4096, "").await;
    let three = w.create(s1(), "three", 4096, "t").await;
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((3, 16384)));

    let err = w
        .try_update(cap_req(&three, 1, 4097))
        .await
        .expect_err("one byte over");
    assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
    assert!(
        err.message()
            .starts_with("BLOCK_BUDGET: 3 blocks, 16384 of 16384 bytes"),
        "{}",
        err.message()
    );
    assert_eq!(w.block_row(&three).await, (1, 4096, "t".into(), false));
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((3, 16384)));
}

/// A cap decrease releases capped bytes, and the freed bytes admit a create.
#[tokio::test]
async fn a_cap_decrease_releases_bytes() {
    let w = World::fresh("block_db_budget_cap_lower").await;
    let one = w.create(s1(), "one", 8192, "").await;
    w.create(s1(), "two", 8192, "").await;
    w.try_update(cap_req(&one, 1, 4096)).await.expect("lower");
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((2, 12288)));
    w.create(s1(), "three", 4096, "").await;
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((3, 16384)));
    // The same cap is no change to the budget, and still a new version.
    let meta = w.try_update(cap_req(&one, 2, 4096)).await.expect("same");
    assert_eq!(meta.version, 3);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((3, 16384)));
}
