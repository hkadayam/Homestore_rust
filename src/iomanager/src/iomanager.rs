use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    },
};

#[cfg(feature = "glommio")]
use crate::glommio::{IOManagerImpl, LockId, Reactor, ReactorId};
#[cfg(feature = "tokio")]
use crate::tokio::{IOManagerImpl, LockId, Reactor, ReactorId};

/// Backend-specific implementation trait for IOManager.
/// Implementations must provide reactor spawning, task dispatch, and lifecycle
/// management.
pub trait IOManagerImplTrait {
    /// Spawn the specified number of reactors/executors.
    fn spawn_reactors(num_reactors: usize) -> Result<Vec<Reactor>, &'static str>;

    /// Get the current reactor ID, or 0 if not on a reactor thread.
    fn current_reactor_id() -> ReactorId;

    /// Spawn a future on the given reactor.
    fn spawn_on_reactor<F>(reactor: &Reactor, fut: F)
    where
        F: Future<Output = ()> + 'static + Send;

    /// Spawn a future on the given reactor and return its result.
    fn spawn_on_reactor_with_result<F, R>(reactor: &Reactor, fut: F) -> impl Future<Output = R> + Send
    where
        F: Future<Output = R> + 'static + Send,
        R: Send + 'static;

    /// Execute a closure on each reactor sequentially, collecting results.
    fn spawn_on_all_sequential<F, Fut, R>(reactors: &[Reactor], f: F) -> impl Future<Output = Vec<R>> + Send
    where
        F: Fn(ReactorId) -> Fut + Send,
        Fut: Future<Output = R> + 'static + Send,
        R: Send + 'static;

    /// Execute a closure on each reactor in parallel (fire and forget).
    fn spawn_on_all_parallel<F, Fut>(reactors: &[Reactor], f: F)
    where
        F: Fn(ReactorId) -> Fut + Send,
        Fut: Future<Output = ()> + 'static + Send;

    /// Shutdown all reactors gracefully.
    fn shutdown_reactors(reactors: &[Reactor]) -> impl Future<Output = Result<(), &'static str>> + Send;

    /// Yield control back to the executor to allow other tasks to run.
    ///
    /// For glommio: Uses yield_if_needed() - smart yielding that only yields if necessary
    /// For tokio: Uses yield_now() - unconditional yielding
    fn yield_now() -> impl Future<Output = ()> + Send;
}

/// Unified IOManager with common functionality and backend-specific delegation.
pub struct IOManager {
    pub num_reactors: usize,
    pub reactors: Vec<Reactor>,
    lock_id_ctr: AtomicU64,
    shutting_down: AtomicU64, // 0 = running, 1 = shutting down
    spawn_rr: AtomicU64,      // round-robin counter for task scheduling
}

impl IOManager {
    fn new(num_reactors: usize) -> Result<Self, &'static str> {
        let reactors = IOManagerImpl::spawn_reactors(num_reactors)?;

        Ok(Self {
            num_reactors,
            reactors,
            lock_id_ctr: AtomicU64::new(1),
            shutting_down: AtomicU64::new(0),
            spawn_rr: AtomicU64::new(0),
        })
    }

    pub fn num_reactors(&self) -> usize { self.num_reactors }

    pub fn alloc_lock_id(&self) -> u64 { self.lock_id_ctr.fetch_add(1, Ordering::Relaxed) }

    pub fn reactor(&self, rid: ReactorId) -> &Reactor { &self.reactors[rid] }

    pub fn current_reactor(&self) -> Option<&Reactor> {
        let rid = IOManagerImpl::current_reactor_id();
        if rid < self.num_reactors {
            Some(&self.reactors[rid])
        } else {
            None
        }
    }

    /// Return current reactor id if running on a reactor thread, else 0.
    pub fn current_reactor_id(&self) -> ReactorId { IOManagerImpl::current_reactor_id() }

    pub fn wake(&self, rid: ReactorId, lock_id: LockId) { self.reactors[rid].wake(lock_id); }

    /// Spawn a future onto a reactor using round-robin selection.
    /// Similar to std::thread::spawn but for async tasks returning ().
    pub fn spawn<F>(&self, fut: F)
    where
        F: Future<Output = ()> + 'static + Send,
    {
        let idx = (self.spawn_rr.fetch_add(1, Ordering::Relaxed) as usize) % self.num_reactors;
        IOManagerImpl::spawn_on_reactor(&self.reactors[idx], fut);
    }

    /// Spawn a future onto a specific reactor.
    ///
    /// This method allows you to explicitly choose which reactor should execute
    /// the provided future. This is useful when you need reactor-affinity
    /// for thread-local data or when you want to ensure work is processed
    /// on a specific reactor to avoid contention.
    ///
    /// # Arguments
    ///
    /// * `reactor_id` - The ID of the reactor to spawn the future on (must be < num_reactors)
    /// * `fut` - The future to execute
    ///
    /// # Panics
    ///
    /// Panics if reactor_id >= num_reactors
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use iomanager::iomanager;
    /// # async fn example() {
    /// iomanager().spawn_on_reactor(2, async {
    ///     // This runs on reactor 2
    ///     println!("Running on reactor 2");
    /// });
    /// # }
    /// ```
    pub fn spawn_on_reactor<F>(&self, reactor_id: ReactorId, fut: F)
    where
        F: Future<Output = ()> + 'static + Send,
    {
        assert!(
            reactor_id < self.num_reactors,
            "reactor_id {} out of bounds (num_reactors={})",
            reactor_id,
            self.num_reactors
        );
        IOManagerImpl::spawn_on_reactor(&self.reactors[reactor_id], fut);
    }

    /// Spawn a future on a specific reactor and wait for its result.
    ///
    /// This method spawns a future on the specified reactor and returns its result.
    /// Unlike `spawn_on_reactor` which only accepts futures returning (), this method
    /// allows you to get a return value from the spawned task.
    ///
    /// # Arguments
    ///
    /// * `reactor_id` - The ID of the reactor to spawn the future on (must be < num_reactors)
    /// * `fut` - The future to execute, which returns a value of type R
    ///
    /// # Returns
    ///
    /// The result of executing the future on the specified reactor.
    ///
    /// # Panics
    ///
    /// Panics if reactor_id >= num_reactors
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use iomanager::iomanager;
    /// # async fn example() {
    /// let result = iomanager().spawn_on_reactor_with_result(2, async move {
    ///     // This runs on reactor 2 and returns a value
    ///     42
    /// }).await;
    /// assert_eq!(result, 42);
    /// # }
    /// ```
    pub async fn spawn_on_reactor_with_result<F, R>(&self, reactor_id: ReactorId, fut: F) -> R
    where
        F: Future<Output = R> + 'static + Send,
        R: Send + 'static,
    {
        assert!(
            reactor_id < self.num_reactors,
            "reactor_id {} out of bounds (num_reactors={})",
            reactor_id,
            self.num_reactors
        );
        IOManagerImpl::spawn_on_reactor_with_result(&self.reactors[reactor_id], fut).await
    }

    /// Spawn a closure on each reactor sequentially, awaiting completion before
    /// proceeding to the next.
    ///
    /// This method executes the provided closure on each reactor in order
    /// (0..num_reactors), waiting for each invocation to complete before
    /// moving to the next reactor. This is useful for collection operations
    /// where you want to process thread-local state from each reactor
    /// and merge results incrementally.
    ///
    /// # Arguments
    ///
    /// * `f` - An async closure that takes the reactor ID and returns a Future<Output = R>
    ///
    /// # Returns
    ///
    /// A Vec<R> containing the result from each reactor in order.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use iomanager::iomanager;
    /// # async fn example() {
    /// let results = iomanager().spawn_on_all_sequential(|rid| async move {
    ///     // Access thread-local data on reactor `rid`
    ///     rid * 2
    /// }).await;
    /// # }
    /// ```
    pub async fn spawn_on_all_sequential<F, Fut, R>(&self, f: F) -> Vec<R>
    where
        F: Fn(ReactorId) -> Fut + Send,
        Fut: Future<Output = R> + 'static + Send,
        R: Send + 'static,
    {
        IOManagerImpl::spawn_on_all_sequential(&self.reactors, f).await
    }

    /// Spawn a closure on each reactor in parallel without waiting.
    ///
    /// This method executes the provided closure on all reactors concurrently,
    /// spawning tasks on each reactor and returning immediately without waiting
    /// for completion. This is useful for fire-and-forget operations like
    /// background cache filling or cleanup tasks.
    ///
    /// # Arguments
    ///
    /// * `f` - An async closure that takes the reactor ID and returns a Future<Output = ()>
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use iomanager::iomanager;
    /// # async fn example() {
    /// // Spawn background cache fill tasks on all reactors
    /// iomanager().spawn_on_all_parallel(|rid| async move {
    ///     // This runs concurrently on all reactors
    ///     fill_cache_for_reactor(rid).await;
    /// });
    /// # }
    /// # async fn fill_cache_for_reactor(rid: usize) {}
    /// ```
    pub fn spawn_on_all_parallel<F, Fut>(&self, f: F)
    where
        F: Fn(ReactorId) -> Fut + Send,
        Fut: Future<Output = ()> + 'static + Send,
    {
        IOManagerImpl::spawn_on_all_parallel(&self.reactors, f)
    }

    pub async fn shutdown(&self) -> Result<(), &'static str> {
        if self.shutting_down.compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst).is_err() {
            return Err("Shutdown already in progress or completed");
        }
        IOManagerImpl::shutdown_reactors(&self.reactors).await
    }

    /// Yield control back to the executor to allow other tasks to run.
    ///
    /// This method allows long-running operations to periodically yield control
    /// back to the executor, preventing starvation of other tasks.
    ///
    /// # Backend Behavior
    ///
    /// - **glommio**: Uses `yield_if_needed()` - smart yielding that only yields if the task has
    ///   been running for a while and other tasks are waiting
    /// - **tokio**: Uses `yield_now()` - unconditional yielding
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use iomanager::iomanager;
    /// # async fn example() {
    /// for i in 0..1_000_000 {
    ///     // Do some work
    ///     process_item(i);
    ///
    ///     // Yield every 1000 iterations to prevent blocking other tasks
    ///     if i % 1000 == 0 {
    ///         iomanager().yield_now().await;
    ///     }
    /// }
    /// # fn process_item(i: i32) {}
    /// # }
    /// ```
    pub async fn yield_now(&self) { IOManagerImpl::yield_now().await }

    /// Defer execution of a future on the current reactor.
    ///
    /// This is a convenience method that spawns a future on the current reactor,
    /// effectively deferring its execution. This is equivalent to calling
    /// `spawn_on_reactor(current_reactor_id(), fut)`.
    ///
    /// This is useful when you want to defer work to run asynchronously on the
    /// same reactor without blocking the current task.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use iomanager::iomanager;
    /// # async fn example() {
    /// // Defer some cleanup work to run later on this reactor
    /// iomanager().defer_run(async {
    ///     // This runs asynchronously on the current reactor
    ///     perform_cleanup();
    /// });
    /// # fn perform_cleanup() {}
    /// # }
    /// ```
    pub fn defer_run<F>(&self, fut: F)
    where
        F: Future<Output = ()> + 'static + Send,
    {
        let reactor_id = self.current_reactor_id();
        self.spawn_on_reactor(reactor_id, fut);
    }
}

static IO_MANAGER: OnceLock<IOManager> = OnceLock::new();

pub fn init_iomanager(num_reactors: usize) -> Result<(), &'static str> {
    let mgr = IOManager::new(num_reactors)?;
    IO_MANAGER.set(mgr).map_err(|_| "IOManager already initialized")?;
    Ok(())
}

pub fn iomanager() -> &'static IOManager { IO_MANAGER.get().expect("IOManager not initialized") }

pub async fn shutdown_iomanager() -> Result<(), &'static str> { iomanager().shutdown().await }
