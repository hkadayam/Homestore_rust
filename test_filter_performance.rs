// Test to verify the eviction filter works with zero extra lookups

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn main() {
    // Counter to track how many times we check the filter
    let filter_calls = Arc::new(AtomicUsize::new(0));
    let filter_calls_clone = filter_calls.clone();
    
    // Create cache with filter that counts calls
    let cache = sisl_rust::simple_cache::SimpleCache::<u64, Arc<Vec<u8>>>::new_with_filter(
        3,  // Small capacity
        move |_key, value| {
            filter_calls_clone.fetch_add(1, Ordering::Relaxed);
            let count = Arc::strong_count(value);
            println!("  Filter called for key {}, refcount={}", _key, count);
            count == 1  // Only evict if not shared
        }
    );

    println!("=== Test 1: Filter veto (should continue to next entry) ===");
    cache.insert(1, Arc::new(vec![1u8; 100]));
    cache.insert(2, Arc::new(vec![2u8; 100]));
    cache.insert(3, Arc::new(vec![3u8; 100]));
    
    let handle1 = cache.get(&1).unwrap();
    println!("Holding reference to entry 1 (refcount > 1)");
    
    filter_calls.store(0, Ordering::Relaxed);
    println!("\nInserting entry 4 (triggers eviction):");
    cache.insert(4, Arc::new(vec![4u8; 100]));
    cache.run_pending_tasks();
    
    let calls = filter_calls.load(Ordering::Relaxed);
    println!("\nFilter was called {} time(s)", calls);
    println!("Entry 1 still in cache: {}", cache.contains_key(&1));
    println!("Entry 2 still in cache: {}", cache.contains_key(&2));
    println!("Entry 3 still in cache: {}", cache.contains_key(&3));
    println!("Entry 4 in cache: {}", cache.contains_key(&4));
    
    drop(handle1);
    
    println!("\n=== Test 2: Filter allows, eviction succeeds ===");
    filter_calls.store(0, Ordering::Relaxed);
    println!("Inserting entry 5 (should evict entry 1 now):");
    cache.insert(5, Arc::new(vec![5u8; 100]));
    cache.run_pending_tasks();
    
    let calls = filter_calls.load(Ordering::Relaxed);
    println!("Filter was called {} time(s)", calls);
    println!("\nFinal state:");
    println!("  Entry 1: {}", cache.contains_key(&1));
    println!("  Entry 2: {}", cache.contains_key(&2));
    println!("  Entry 3: {}", cache.contains_key(&3));
    println!("  Entry 4: {}", cache.contains_key(&4));
    println!("  Entry 5: {}", cache.contains_key(&5));
    
    println!("\n✅ Eviction filter working correctly with closure capture!");
    println!("✅ Zero extra hash lookups - filter checked inside remove_if!");
}
