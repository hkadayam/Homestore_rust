use std::future::Future;

use super::{Reactor, ReactorId};
use crate::iomanager::IOManagerImplTrait;

/// Tokio-specific implementation of IOManagerImpl.
pub struct IOManagerImpl;

impl IOManagerImplTrait for IOManagerImpl {
    fn spawn_reactors(num_reactors: usize) -> Result<Vec<Reactor>, &'static str> {
        Ok(Reactor::spawn_all(num_reactors))
    }

    fn current_reactor_id() -> ReactorId {
        // Tokio doesn't have reactor affinity, always return 0
        0
    }

    fn spawn_on_reactor<F>(_reactor: &Reactor, fut: F)
    where
        F: Future<Output = ()> + 'static + Send,
    {
        tokio::spawn(fut);
    }

    async fn spawn_on_reactor_with_result<F, R>(_reactor: &Reactor, fut: F) -> R
    where
        F: Future<Output = R> + 'static + Send,
        R: Send + 'static,
    {
        tokio::spawn(fut).await.expect("Task panicked")
    }

    async fn spawn_on_all_sequential<F, Fut, R>(reactors: &[Reactor], f: F) -> Vec<R>
    where
        F: Fn(ReactorId) -> Fut + Send,
        Fut: Future<Output = R> + 'static + Send,
        R: Send + 'static,
    {
        let mut results = Vec::with_capacity(reactors.len());
        for rid in 0..reactors.len() {
            let result = f(rid).await;
            results.push(result);
        }
        results
    }

    fn spawn_on_all_parallel<F, Fut>(reactors: &[Reactor], f: F)
    where
        F: Fn(ReactorId) -> Fut + Send,
        Fut: Future<Output = ()> + 'static + Send,
    {
        for rid in 0..reactors.len() {
            let fut = f(rid);
            tokio::spawn(fut);
        }
    }

    async fn shutdown_reactors(reactors: &[Reactor]) -> Result<(), &'static str> {
        for r in reactors {
            r.shutdown().await;
        }
        Ok(())
    }

    async fn yield_now() {
        // Use tokio's unconditional yielding
        tokio::task::yield_now().await
    }
}
