mod iomanager;

#[cfg(feature = "glommio")]
mod glommio;
#[cfg(feature = "tokio")]
mod tokio;

// Export backend-specific types
#[cfg(feature = "glommio")]
pub use crate::glommio::{
    current_reactor_id, AsyncMutex, AsyncMutexGuard, AsyncRwLock, AsyncRwReadGuard, AsyncRwWriteGuard, DriveInterface,
    IOBuffer, IoDevice, LockId, Reactor, ReactorId, WakeMsg,
};
pub use crate::iomanager::{init_iomanager, iomanager, IOManager};
#[cfg(feature = "tokio")]
pub use crate::tokio::{
    current_reactor_id, AsyncMutex, AsyncMutexGuard, AsyncRwLock, AsyncRwReadGuard, AsyncRwWriteGuard, DriveInterface,
    IOBuffer, IoDevice, LockId, Reactor, ReactorId,
};
