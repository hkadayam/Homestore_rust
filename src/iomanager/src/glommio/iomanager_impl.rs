use std::future::Future;

use glommio::channels::shared_channel;

use super::{current_reactor_id, Reactor, ReactorId};
use crate::iomanager::IOManagerImplTrait;

/// Glommio-specific implementation of IOManagerImpl.
pub struct IOManagerImpl;

impl IOManagerImplTrait for IOManagerImpl {
    fn spawn_reactors(num_reactors: usize) -> Result<Vec<Reactor>, &'static str> {
        Reactor::spawn_all(num_reactors).map_err(|_| "executor spawn failed")
    }

    fn current_reactor_id() -> ReactorId { current_reactor_id().unwrap_or(0) }

    fn spawn_on_reactor<F>(reactor: &Reactor, fut: F)
    where
        F: Future<Output = ()> + 'static + Send,
    {
        reactor.spawn_future(Box::pin(fut));
    }

    async fn spawn_on_reactor_with_result<F, R>(reactor: &Reactor, fut: F) -> R
    where
        F: Future<Output = R> + 'static + Send,
        R: Send + 'static,
    {
        let (sender, receiver) = shared_channel::new_bounded::<R>(1);
        Self::spawn_on_reactor(reactor, async move {
            let result = fut.await;
            let _ = sender.send(result).await;
        });
        receiver.recv().await.expect("Failed to receive result from reactor")
    }

    async fn spawn_on_all_sequential<F, Fut, R>(reactors: &[Reactor], f: F) -> Vec<R>
    where
        F: Fn(ReactorId) -> Fut,
        Fut: Future<Output = R> + 'static,
        R: Send + 'static,
    {
        let mut results = Vec::with_capacity(reactors.len());

        for (rid, reactor) in reactors.iter().enumerate() {
            let (sender, receiver) = shared_channel::new_bounded::<R>(1);
            let fut = f(rid);

            Self::spawn_on_reactor(reactor, async move {
                let result = fut.await;
                let _ = sender.send(result).await;
            });

            // Await result from this reactor before proceeding to next
            if let Ok(result) = receiver.recv().await {
                results.push(result);
            }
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
            Self::spawn_on_reactor(&reactors[rid], fut);
        }
    }

    async fn shutdown_reactors(reactors: &[Reactor]) -> Result<(), &'static str> {
        for r in reactors {
            r.shutdown().await;
        }
        Ok(())
    }

    async fn yield_now() {
        // Use glommio's smart yielding - only yields if necessary
        glommio::yield_if_needed().await
    }
}
