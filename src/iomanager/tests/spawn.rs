#![cfg(feature = "tokio")]
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use iomanager::{init_iomanager, iomanager};

#[tokio::test]
async fn test_iomanager_spawn_increments_counter() {
    let _ = init_iomanager(4);
    let counter = Arc::new(AtomicUsize::new(0));
    for _ in 0..32 {
        let c = counter.clone();
        iomanager().spawn(async move {
            c.fetch_add(1, Ordering::Relaxed);
        });
    }
    // Yield a few times to let tasks run.
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(counter.load(Ordering::Relaxed), 32, "all spawned tasks should have run");
}
