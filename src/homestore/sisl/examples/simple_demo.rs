use std::sync::{Arc, RwLock};

use sisl_rust::{AtomicBitset, Bitset};

fn main() {
    println!("SISL Rust Bitset - Type Aliases Demo");
    println!("====================================");

    // Regular bitset - no thread safety overhead
    let mut bitset = Bitset::new(100, 1);
    bitset.set_bit(42);
    println!("Bitset: bit 42 = {}", bitset.get_bitval(42));

    // Atomic bitset - atomic operations for individual bits
    let mut atomic_bitset = AtomicBitset::new(100, 2);
    atomic_bitset.set_bit(24);
    println!("AtomicBitset: bit 24 = {}", atomic_bitset.get_bitval(24));

    // For thread safety, wrap in Arc<RwLock<>>
    let thread_safe_bitset = Arc::new(RwLock::new(Bitset::new(100, 3)));

    // Write operation
    {
        let mut guard = thread_safe_bitset.write().unwrap();
        guard.set_bit(99);
        println!("ThreadSafe Bitset: Set bit 99");
    }

    // Read operation
    {
        let guard = thread_safe_bitset.read().unwrap();
        println!("ThreadSafe Bitset: bit 99 = {}", guard.get_bitval(99));
    }

    println!("\nKey Benefits:");
    println!("✅ Removed complex const generic thread safety");
    println!("✅ Thread safety is caller's responsibility");
    println!("✅ Clean, simple API with no borrowing conflicts");
    println!("✅ Use Arc<RwLock<Bitset>> for actual thread safety");

    println!("\nAs you requested:");
    println!("- Removed THREAD_SAFE template variable");
    println!("- Removed ThreadSafeResizing complexity");
    println!("- Let caller handle external locking");
}
