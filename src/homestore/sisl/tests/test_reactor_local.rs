/***************************************************************************
 * ******
 *
 * Integration tests for ReactorLocal
 *
 * NOTE: These tests verify that ReactorLocal compiles and provides the
 * correct API. Full integration tests with actual reactor execution would
 * need to be run in a more complex test harness with IOManager properly set
 * up.
 *
 ***************************************************************
 * ***** */

use sisl_rust::reactor_local::ReactorLocal;

#[test]
fn test_reactor_local_compilation() {
    // This test verifies that ReactorLocal can be created and has the expected API.
    // It doesn't actually run on reactors since that requires IOManager
    // initialization in a more complex test setup.

    // Note: This would panic if IOManager is not initialized, but we're just
    // testing compilation and API surface here.
    //
    // In real usage:
    // 1. Initialize IOManager: iomanager::init_iomanager(num_cpus).unwrap();
    // 2. Create ReactorLocal: let counter = ReactorLocal::new(|| 0u64);
    // 3. Access from reactor: *counter.get() += 1;
    // 4. Collect values: counter.collect().await;

    // Verify types compile
    fn _compile_check() {
        let _counter: ReactorLocal<u64> = ReactorLocal::new(|| 0);
        let _vec: ReactorLocal<Vec<String>> = ReactorLocal::new(Vec::new);
        let _option: ReactorLocal<Option<i32>> = ReactorLocal::new(|| None);
    }
}
