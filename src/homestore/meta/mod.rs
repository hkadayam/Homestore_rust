/*********************************************************************************
 * Meta Block Service module
 *********************************************************************************/

pub mod meta_blk;
pub mod meta_client;
pub mod meta_blk_manager;
pub mod module_meta_blk;
// Temporarily disabled for isolated meta block manager testing
// pub mod meta_blk_service;
// pub mod meta_sb;

pub use meta_blk::*;
pub use meta_client::*;
pub use meta_blk_manager::*;
pub use module_meta_blk::*;
// pub use meta_blk_service::*;
// pub use meta_sb::*;

#[cfg(test)]
mod tests;
