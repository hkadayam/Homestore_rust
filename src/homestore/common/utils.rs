/***************************************************************************
 * ****** Modifications Copyright 2017-2019 eBay Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 ***************************************************************
 * ***** */

//! Common utility functions for Homestore

use std::time::{SystemTime, UNIX_EPOCH};

/// Get current timestamp in nanoseconds since UNIX epoch
///
/// # Returns
/// Current time in nanoseconds since 1970-01-01 00:00:00 UTC
///
/// # Example
/// ```ignore
/// let start = now();
/// // ... do some work ...
/// let elapsed_ms = get_elapsed_time_ms(start);
/// ```
#[inline]
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("System clock is before UNIX epoch")
        .as_nanos() as u64
}

/// Get elapsed time in nanoseconds since a given timestamp
///
/// # Arguments
/// - `start_ns`: Starting timestamp in nanoseconds (from `now()`)
///
/// # Returns
/// Elapsed time in nanoseconds
#[inline]
pub fn get_elapsed_time_ns(start_ns: u64) -> u64 {
    now().saturating_sub(start_ns)
}

/// Get elapsed time in microseconds since a given timestamp
///
/// # Arguments
/// - `start_ns`: Starting timestamp in nanoseconds (from `now()`)
///
/// # Returns
/// Elapsed time in microseconds
#[inline]
pub fn get_elapsed_time_us(start_ns: u64) -> u64 {
    get_elapsed_time_ns(start_ns) / 1_000
}

/// Get elapsed time in milliseconds since a given timestamp
///
/// # Arguments
/// - `start_ns`: Starting timestamp in nanoseconds (from `now()`)
///
/// # Returns
/// Elapsed time in milliseconds
#[inline]
pub fn get_elapsed_time_ms(start_ns: u64) -> u64 {
    get_elapsed_time_ns(start_ns) / 1_000_000
}

/// Get elapsed time in seconds since a given timestamp
///
/// # Arguments
/// - `start_ns`: Starting timestamp in nanoseconds (from `now()`)
///
/// # Returns
/// Elapsed time in seconds
#[inline]
pub fn get_elapsed_time_sec(start_ns: u64) -> u64 {
    get_elapsed_time_ns(start_ns) / 1_000_000_000
}

/// Get elapsed time as a Duration since a given timestamp
///
/// # Arguments
/// - `start_ns`: Starting timestamp in nanoseconds (from `now()`)
///
/// # Returns
/// Elapsed time as std::time::Duration
///
/// # Example
/// ```ignore
/// let start = now();
/// // ... do some work ...
/// let elapsed = get_elapsed_duration(start);
/// if elapsed > Duration::from_secs(5) {
///     println!("Took too long!");
/// }
/// ```
#[inline]
pub fn get_elapsed_duration(start_ns: u64) -> std::time::Duration {
    std::time::Duration::from_nanos(get_elapsed_time_ns(start_ns))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_time_functions() {
        let start = now();
        
        // Small delay
        std::thread::sleep(std::time::Duration::from_millis(10));
        
        // Capture elapsed time once to ensure consistent measurements
        let elapsed_ns = get_elapsed_time_ns(start);
        
        // Derive other measurements from the captured ns value
        let elapsed_us = elapsed_ns / 1_000;
        let elapsed_ms = elapsed_us / 1_000;
        
        // Should be at least 10ms
        assert!(elapsed_ms >= 10, "Expected at least 10ms, got {}ms", elapsed_ms);
        assert!(elapsed_us >= 10_000, "Expected at least 10000us, got {}us", elapsed_us);
        assert!(elapsed_ns >= 10_000_000, "Expected at least 10000000ns, got {}ns", elapsed_ns);
        
        // Test the convenience functions work correctly
        assert!(get_elapsed_time_us(start) >= 10_000);
        assert!(get_elapsed_time_ms(start) >= 10);
        
        // Test get_elapsed_duration
        let duration = get_elapsed_duration(start);
        assert!(duration >= std::time::Duration::from_millis(10));
    }
    
    #[test]
    fn test_elapsed_time_sec() {
        let start = now();
        std::thread::sleep(std::time::Duration::from_millis(1500));
        
        let elapsed_sec = get_elapsed_time_sec(start);
        assert!(elapsed_sec >= 1, "Expected at least 1 second");
    }
}

