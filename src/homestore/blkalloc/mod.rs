/***************************************************************************
 * ****** Block Allocator module
 ***************************************************************
 * ***** */

// pub mod append_blk_allocator; // TODO: Update to new BlkAllocator trait signature
pub mod bitmap_blk_allocator;
pub mod blk_allocator;
pub mod fixed_blk_allocator;
pub mod varsize_blk_allocator;

pub use bitmap_blk_allocator::*;
pub use blk_allocator::*;
