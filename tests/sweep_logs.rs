//! No block content in any sweep log line (stage B8, yaadgaar #1247). Its own
//! test binary, so the captured subscriber, with `log` bridged, sees every
//! line a pass emits on any thread.

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use support::{seed_claims, seed_tombstones, World};
use yadgar_block_db::sweep::{self, ClaimBatch, TombstoneBatch};
use yadgar_sweep::{run_pass, Hooks, Inject, Outcome};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("captured").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Erased tombstones carry content `secret-content-<i>`, names
/// `secret-name-<i>`, ids `yadgar:block:secret-<i>` and owner `u-secret-`;
/// deleted claims carry keys `secret-key-<i>`. A pass of each, one with a
/// refused attempt so the error path's lines are read too, logs the module
/// and none of those.
#[tokio::test(flavor = "multi_thread")]
async fn no_sweep_log_line_carries_block_content_or_a_key() {
    let out = Captured::default();
    let writer = out.clone();
    tracing_log::LogTracer::init().expect("bridge log into tracing");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");

    let w = World::fresh("block_db_sweep_logs").await;
    seed_tombstones(&w.pool, "secret-", 1500, 31 * 86_400).await;
    seed_claims(&w.pool, "secret-key-", 1500, 31).await;
    out.0.lock().expect("captured").clear();

    let tombstones = sweep::tombstone_spec(30)
        .expect("spec")
        .with_hooks(Hooks::new().inject([Inject::Deadlock]));
    let t = run_pass(&w.pool, &tombstones, &TombstoneBatch).await;
    let c = run_pass(&w.pool, &sweep::claim_spec(30).expect("spec"), &ClaimBatch).await;
    assert_eq!((t.outcome, t.deleted), (Outcome::Ok, 1500));
    assert_eq!((c.outcome, c.deleted), (Outcome::Ok, 1500));

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        text.contains("blockdb"),
        "the pass lines name the module: {text}"
    );
    for secret in ["secret-content-", "secret-name-", "secret-", "u-secret-"] {
        assert!(
            !text.contains(secret),
            "`{secret}` reached a log line:\n{text}"
        );
    }
}
