# VDev ID Refactoring Complete

## Summary

Refactored `DeviceManager` and VDev implementations to use `vdev_id` as the primary identifier instead of `name`. The `name` is now only for display purposes, while `vdev_id` is the authoritative lookup key.

## Key Changes

### 1. DeviceManager State Structure

**Before:**
```rust
struct DeviceManagerState {
    /// All virtual devices (indexed by vdev_name)
    all_vdevs: HashMap<String, Arc<VirtualDev>>,
    // ...
}
```

**After:**
```rust
struct DeviceManagerState {
    /// All virtual devices (indexed by vdev_id - the unique identifier)
    /// Note: vdev name is for display purposes only, vdev_id is the authoritative lookup key
    all_vdevs: HashMap<u32, Arc<VirtualDev>>,
    // ...
}
```

### 2. API Changes

#### `DeviceManager::get_vdev()`

**Before:**
```rust
pub fn get_vdev(&self, vdev_name: &str) -> Option<Arc<VirtualDev>>
```

**After:**
```rust
/// Get virtual device by ID (the authoritative lookup method)
pub fn get_vdev(&self, vdev_id: u32) -> Option<Arc<VirtualDev>>
```

#### `DeviceManager::destroy_vdev()`

**Before:**
```rust
pub async fn destroy_vdev(&self, vdev_name: &str) -> io::Result<()>
```

**After:**
```rust
/// Destroy a virtual device by ID
///
/// This performs a crash-safe two-stage destroy:
/// 1. Mark VDevInfo as free and persist (crash-safe checkpoint)
/// 2. Clean up resources and update bitmaps
pub async fn destroy_vdev(&self, vdev_id: u32) -> io::Result<()>
```

#### `DeviceManager::expand_vdev()`

**Before:**
```rust
pub async fn expand_vdev(
    &self,
    vdev: &VirtualDev,
    stream_id: u64,  // ❌ Removed (no longer needed)
    chunk_size: u64,
) -> io::Result<Arc<Chunk>>
```

**After:**
```rust
/// Expand a virtual device by adding a new chunk
///
/// # Arguments
/// * `vdev` - Reference to the VirtualDev to expand (or can look up by vdev_id)
/// * `chunk_size` - Size of the new chunk to create
pub async fn expand_vdev(
    &self,
    vdev: &VirtualDev,
    chunk_size: u64,
) -> io::Result<Arc<Chunk>>
```

### 3. Internal Updates

All internal operations now use `vdev_id`:

- ✅ **`create_vdev()`**: Inserts by `vdev_id` instead of name
- ✅ **`load_vdevs()`**: Inserts by `vdev_id` for all loaded VDevs
- ✅ **`destroy_vdev()`**: Looks up and removes by `vdev_id`
- ✅ **`get_vdev()`**: Looks up by `vdev_id`

### 4. VDev Implementation Updates

Both `SimpleLogStreamVdev` and `FixedBlkStreamVdev` updated to destroy by ID:

**Before:**
```rust
pub async fn destroy(self) -> io::Result<()> {
    // ...
    device_mgr.destroy_vdev(&self.vdev.name()).await?;  // ❌ Used name
    // ...
}
```

**After:**
```rust
pub async fn destroy(self) -> io::Result<()> {
    let vdev_id = self.vdev.vdev_id();
    // ...
    device_mgr.destroy_vdev(vdev_id).await?;  // ✅ Uses ID
    // ...
}
```

## Benefits

1. **✅ Unique Identifier**: `vdev_id` is guaranteed unique and immutable
2. **✅ Efficient Lookup**: Integer hash lookup is faster than string lookup
3. **✅ No Name Conflicts**: Multiple VDevs can have same "display name" if needed
4. **✅ Clear Semantics**: `vdev_id` for operations, `name` for logging/display only
5. **✅ API Consistency**: All VDev operations use the same identifier type

## Name Semantics

Going forward:
- **`vdev_id`**: Unique, immutable identifier assigned at creation (u32)
- **`vdev_name`**: Human-readable display name, can include variant info (String)
  - Suggested pattern: `"{variant_name}_{vdev_id}"` (e.g., "log_stream_5", "index_7")
  - Used only for printing/logging purposes
  - Not guaranteed to be unique (though typically is)

## Migration Notes

Any code that previously called:
```rust
device_mgr.get_vdev("my_vdev_name")
device_mgr.destroy_vdev("my_vdev_name")
```

Should now use:
```rust
device_mgr.get_vdev(vdev_id)
device_mgr.destroy_vdev(vdev_id)
```

If you only have a VDev reference:
```rust
let vdev_id = vdev.vdev_id();  // Always available
device_mgr.destroy_vdev(vdev_id).await?;
```

## Compilation Status

✅ All changes compile successfully with no errors in:
- `device_manager.rs`
- `simple_log_stream_vdev.rs`
- `fixed_blk_stream_vdev.rs`
- `virtual_dev.rs`
