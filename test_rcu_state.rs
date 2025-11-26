// Simple test to verify RcuPtr integration in FixedBlkAllocator

use sisl_rust::RcuPtr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum State {
    #[default]
    Recovering,
    Active,
}

fn main() {
    // Create RcuPtr with Recovering state
    let mut state = RcuPtr::new(State::Recovering);
    
    // Read state (lock-free)
    let guard = state.read();
    println!("Initial state: {:?}", *guard);
    assert_eq!(*guard, State::Recovering);
    drop(guard);
    
    // Update to Active
    state.update(State::Active);
    
    // Read updated state
    let guard = state.read();
    println!("Updated state: {:?}", *guard);
    assert_eq!(*guard, State::Active);
    
    println!("✓ RcuPtr state management works correctly!");
}
