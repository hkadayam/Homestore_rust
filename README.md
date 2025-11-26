# HomeStore Rust

Rust implementation of HomeStore device management, ported from C++.

## Overview

This workspace contains a Rust port of the physical device management layer from HomeStore, utilizing modern async I/O with `tokio_uring` for high-performance device operations.

## Structure

```
src/homestore_rust/
├── sisl/              # SISL Rust library (moved from src/sisl/rust)
│   ├── src/           # Bitset, bitword implementations
│   ├── tests/         # Unit tests
│   └── Cargo.toml
│
└── device/            # Device management (ported from HomeStore C++)
    ├── types.rs       # Core types (ChunkInfo, DevInfo, etc.)
    ├── drive_interface.rs  # I/O interface using tokio_uring
    ├── physical_dev.rs     # Physical device implementation
    └── mod.rs
```

## Components

### Device Module

The device module provides:

- **PhysicalDev**: Physical device management with superblock I/O, chunk allocation, and device lifecycle
- **DriveInterface**: Async and sync I/O operations using `tokio_uring` for io_uring-based operations
- **ChunkInfo**: On-disk chunk metadata structure
- **Stream**: Chunk organization into streams for parallel I/O

### Key Features

1. **Async I/O with io_uring**: Uses `tokio_uring` crate for high-performance async operations
2. **Sync I/O Support**: Fallback sync operations using standard file I/O
3. **Device Caching**: Global cache for opened devices to avoid redundant opens
4. **Chunk Management**: Create, load, and remove chunks with persistent metadata
5. **Superblock I/O**: Read/write superblock with optional footer mirroring
6. **Stream-based Organization**: Chunks organized into streams based on offset

## Ported from C++

This module is a direct port of `/Users/hkadayam/src/HomeStore/src/lib/device/physical_dev.cpp` with the following adaptations:

- **Folly Futures** → **tokio async/await**: Async operations use Rust's native async/await
- **iomgr::DriveInterface** → **tokio_uring**: I/O operations use io_uring via tokio_uring crate
- **boost::icl::split_interval_set** → **BTreeSet<Range>**: Interval tracking using standard collections
- **sisl::Bitset** → **Custom Bitset**: Simple bitset implementation (could use a crate)
- **std::error_code** → **std::io::Result**: Error handling using Rust's Result type
- **Metrics** → **Placeholder**: Metrics collection framework to be implemented

## Building

```bash
cd /Users/hkadayam/src/Homestore_rust
cargo build --release
```

## Testing

```bash
cargo test
```

## Dependencies

- `tokio`: Async runtime
- `tokio-uring`: io_uring integration for async I/O
- `libc`: System constants (O_DIRECT, etc.)
- `once_cell`: Global static initialization

## Future Work

1. Implement proper metrics collection (histogram, counters)
2. Use a production-ready bitset crate instead of custom implementation
3. Add comprehensive error handling and recovery
4. Implement batch I/O submission
5. Add support for vectored I/O optimization
6. Complete superblock format/parsing implementation
7. Add integration tests with real devices

## License

Apache License 2.0
