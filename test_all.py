"""
Comprehensive Test Suite for Distributed Concurrency Control

Tests all three tasks:
1. Lock Manager (S2PL)
2. Deadlock Prevention
3. Deadlock Detection

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

import unittest
import threading
import time
from transaction import Transaction, TransactionState, LockMode
from lock_manager import LockManager
from database_node import DatabaseNode
from coordinator import TwoPhaseCommitCoordinator
from deadlock_detector import DeadlockDetector


class TestLockManager(unittest.TestCase):
    """Test Task #1: Lock Manager implementation."""
    
    def setUp(self):
        """Create fresh lock manager for each test."""
        self.lock_manager = LockManager("test_node", strict_mode=True)
        self.txn1 = Transaction(1)
        self.txn2 = Transaction(2)
    
    def test_shared_lock_compatibility(self):
        """Test multiple transactions can hold SHARED locks simultaneously."""
        # Both transactions should get shared locks
        result1 = self.lock_manager.lock_shared(self.txn1, "tuple1", timeout=1.0)
        result2 = self.lock_manager.lock_shared(self.txn2, "tuple1", timeout=1.0)
        
        self.assertTrue(result1, "First SHARED lock should succeed")
        self.assertTrue(result2, "Second SHARED lock should succeed")
        
        # Verify both are in lock table
        lock_table = self.lock_manager.lock_tables["tuple1"]
        self.assertIn(1, lock_table.holders)
        self.assertIn(2, lock_table.holders)
    
    def test_exclusive_lock_blocks(self):
        """Test EXCLUSIVE lock blocks other locks."""
        # Txn1 gets exclusive lock
        result1 = self.lock_manager.lock_exclusive(self.txn1, "tuple1", timeout=1.0)
        self.assertTrue(result1, "EXCLUSIVE lock should succeed")
        
        # Txn2 should be blocked (timeout quickly for test)
        result2 = self.lock_manager.lock_shared(self.txn2, "tuple1", timeout=0.5)
        self.assertFalse(result2, "SHARED lock should be blocked by EXCLUSIVE")
    
    def test_lock_upgrade_shared_to_exclusive(self):
        """Test upgrading from SHARED to EXCLUSIVE lock."""
        # Get shared lock
        result1 = self.lock_manager.lock_shared(self.txn1, "tuple1", timeout=1.0)
        self.assertTrue(result1)
        
        # Upgrade to exclusive (should succeed since we're only holder)
        result2 = self.lock_manager.lock_exclusive(self.txn1, "tuple1", timeout=1.0)
        self.assertTrue(result2, "Lock upgrade should succeed")
        
        # Verify it's now exclusive
        lock_table = self.lock_manager.lock_tables["tuple1"]
        self.assertEqual(lock_table.holders[1], LockMode.EXCLUSIVE)
    
    def test_s2pl_holds_locks_until_end(self):
        """Test S2PL holds all locks until transaction commits."""
        # Acquire multiple locks
        self.lock_manager.lock_shared(self.txn1, "tuple1")
        self.lock_manager.lock_exclusive(self.txn1, "tuple2")
        
        # Verify locks are held
        self.assertEqual(len(self.txn1.locks_held), 2)
        
        # Try to release individual lock (should be ignored in strict mode)
        self.lock_manager.unlock_tuple(self.txn1, "tuple1")
        self.assertEqual(len(self.txn1.locks_held), 2, "Locks should not be released individually in S2PL")
        
        # Release all locks
        self.lock_manager.unlock_all(self.txn1)
        self.assertEqual(len(self.txn1.locks_held), 0, "All locks should be released")
    
    def test_wait_die_prevention(self):
        """Test wait-die deadlock prevention."""
        lock_manager = LockManager("test_node", strict_mode=True, deadlock_prevention="wait-die")
        
        # Create older and younger transactions (older has earlier timestamp)
        time.sleep(0.01)  # Ensure different timestamps
        txn_older = Transaction(1)
        time.sleep(0.01)
        txn_younger = Transaction(2)
        
        # Older gets lock first
        lock_manager.lock_exclusive(txn_older, "tuple1")
        
        # Younger tries to get same lock - should be aborted by wait-die
        result = lock_manager.lock_exclusive(txn_younger, "tuple1", timeout=0.5)
        self.assertFalse(result, "Younger transaction should be aborted by wait-die")


class TestRaceConditions(unittest.TestCase):
    """Test prevention of race conditions (lost updates, dirty reads, etc.)."""
    
    def setUp(self):
        """Create database node with initial data."""
        # Use deadlock detection mode (none) instead of prevention for these tests
        # This allows transactions to wait for each other instead of aborting
        self.node = DatabaseNode("node1", initial_data={"balance": 1000})
        self.node.lock_manager.deadlock_prevention = "none"  # Disable wait-die for race condition tests
        self.coordinator = TwoPhaseCommitCoordinator("coord1", [self.node])
    
    def test_lost_update_prevention(self):
        """
        Test prevention of lost update problem.
        
        Scenario:
        - Account has balance = 1000
        - T1: reads 1000, adds 100, writes 1100
        - T2: reads 1000, subtracts 50, writes 950
        - WITHOUT locking: Final balance = 950 (lost T1's update!)
        - WITH S2PL: Final balance = 1050 (correct)
        """
        results = {'t1_success': False, 't2_success': False}
        
        def transaction1():
            """Deposit 100."""
            txn = self.coordinator.begin_transaction(1)
            
            # Read balance for update (acquires EXCLUSIVE lock to prevent upgrade deadlock)
            balance = self.node.read_for_update(txn, "balance")
            if balance is None:
                return
            
            # Add 100
            new_balance = balance + 100
            time.sleep(0.1)  # Simulate processing time
            
            # Write new balance (already have EXCLUSIVE lock)
            if self.node.write(txn, "balance", new_balance):
                results['t1_success'] = self.coordinator.commit_transaction(txn)
        
        def transaction2():
            """Withdraw 50."""
            time.sleep(0.05)  # Start slightly after T1
            txn = self.coordinator.begin_transaction(2)
            
            # Read balance for update (will wait for T1's lock)
            balance = self.node.read_for_update(txn, "balance")
            if balance is None:
                return
            
            # Subtract 50
            new_balance = balance - 50
            
            # Write new balance
            if self.node.write(txn, "balance", new_balance):
                results['t2_success'] = self.coordinator.commit_transaction(txn)
        
        # Run both transactions concurrently
        t1 = threading.Thread(target=transaction1)
        t2 = threading.Thread(target=transaction2)
        
        t1.start()
        t2.start()
        
        t1.join()
        t2.join()
        
        # Both should succeed (one after the other due to locking)
        self.assertTrue(results['t1_success'] or results['t2_success'], 
                       "At least one transaction should succeed")
        
        # Final balance should be 1050 (1000 + 100 - 50)
        final_balance = self.node.get_data_snapshot()["balance"]
        self.assertEqual(final_balance, 1050, 
                        f"Final balance should be 1050, got {final_balance}")
    
    def test_dirty_read_prevention(self):
        """
        Test prevention of dirty reads.
        
        Scenario:
        - T1 writes value = 500
        - T2 reads value = 500 (dirty read if T1 hasn't committed!)
        - T1 aborts (rolls back to 1000)
        - T2 used invalid data!
        
        WITH S2PL: T2 must wait for T1 to commit/abort
        """
        self.node.data["value"] = 1000
        
        read_value = {'t2_read': None}
        
        def transaction1():
            """Write then abort."""
            txn = self.coordinator.begin_transaction(1)
            
            # Write new value
            self.node.write(txn, "value", 500)
            time.sleep(0.2)  # Hold lock for a while
            
            # Abort (simulate error)
            self.node.abort(txn)
        
        def transaction2():
            """Try to read while T1 is active."""
            time.sleep(0.1)  # Start after T1 writes
            txn = self.coordinator.begin_transaction(2)
            
            # Try to read (should wait for T1's lock)
            value = self.node.read(txn, "value")
            read_value['t2_read'] = value
            
            if value is not None:
                self.coordinator.commit_transaction(txn)
        
        t1 = threading.Thread(target=transaction1)
        t2 = threading.Thread(target=transaction2)
        
        t1.start()
        t2.start()
        
        t1.join()
        t2.join()
        
        # T2 should read 1000 (original value), not 500 (aborted value)
        self.assertEqual(read_value['t2_read'], 1000, 
                        "Should not read uncommitted (dirty) value")


class TestDeadlockDetection(unittest.TestCase):
    """Test Task #3: Deadlock Detection."""
    
    def test_simple_cycle_detection(self):
        """Test detection of simple 2-transaction deadlock."""
        node1 = DatabaseNode("node1", {"x": 0, "y": 0})
        node2 = DatabaseNode("node2", {"a": 0, "b": 0})
        
        # Create deadlock detector
        detector = DeadlockDetector([node1.lock_manager, node2.lock_manager])
        
        # Manually create wait-for cycle: T1 -> T2 -> T1
        node1.lock_manager.wait_for_edges[1] = {2}
        node2.lock_manager.wait_for_edges[2] = {1}
        
        # Build global WFG
        wfg = detector._build_global_wfg()
        
        # Detect cycles
        cycles = detector._detect_cycles(wfg)
        
        # Should detect one cycle
        self.assertEqual(len(cycles), 1, f"Should detect 1 cycle, found {len(cycles)}")
        self.assertIn(1, cycles[0])
        self.assertIn(2, cycles[0])
    
    def test_no_false_positives(self):
        """Test that no cycles are detected in acyclic graph."""
        node = DatabaseNode("node1")
        detector = DeadlockDetector([node.lock_manager])
        
        # Create chain: T1 -> T2 -> T3 (no cycle)
        node.lock_manager.wait_for_edges[1] = {2}
        node.lock_manager.wait_for_edges[2] = {3}
        
        wfg = detector._build_global_wfg()
        cycles = detector._detect_cycles(wfg)
        
        self.assertEqual(len(cycles), 0, "Should not detect cycles in acyclic graph")
    
    def test_deterministic_cycle_detection(self):
        """Test that cycle detection is deterministic (explores lowest ID first)."""
        node = DatabaseNode("node1")
        detector = DeadlockDetector([node.lock_manager])
        
        # Create cycle: T3 -> T1 -> T2 -> T3
        node.lock_manager.wait_for_edges[3] = {1}
        node.lock_manager.wait_for_edges[1] = {2}
        node.lock_manager.wait_for_edges[2] = {3}
        
        wfg = detector._build_global_wfg()
        
        # Run detection multiple times - should get same result
        cycle1 = detector._detect_cycles(wfg)
        cycle2 = detector._detect_cycles(wfg)
        cycle3 = detector._detect_cycles(wfg)
        
        self.assertEqual(cycle1, cycle2, "Detection should be deterministic")
        self.assertEqual(cycle2, cycle3, "Detection should be deterministic")


class TestTwoPhaseCommit(unittest.TestCase):
    """Test 2PC coordinator."""
    
    def setUp(self):
        """Create distributed system with 3 nodes."""
        self.node1 = DatabaseNode("node1", {"x": 100})
        self.node2 = DatabaseNode("node2", {"y": 200})
        self.node3 = DatabaseNode("node3", {"z": 300})
        
        self.coordinator = TwoPhaseCommitCoordinator(
            "coordinator",
            [self.node1, self.node2, self.node3]
        )
    
    def test_successful_distributed_commit(self):
        """Test successful commit across multiple nodes."""
        txn = self.coordinator.begin_transaction(1)
        
        # Perform operations on all nodes
        self.node1.write(txn, "x", 150)
        self.node2.write(txn, "y", 250)
        self.node3.write(txn, "z", 350)
        
        # Commit
        result = self.coordinator.commit_transaction(txn)
        
        self.assertTrue(result, "Distributed commit should succeed")
        self.assertTrue(txn.is_committed())
        
        # Verify changes on all nodes
        self.assertEqual(self.node1.data["x"], 150)
        self.assertEqual(self.node2.data["y"], 250)
        self.assertEqual(self.node3.data["z"], 350)
    
    def test_distributed_rollback(self):
        """Test rollback across multiple nodes."""
        txn = self.coordinator.begin_transaction(2)
        
        # Perform operations
        self.node1.write(txn, "x", 999)
        self.node2.write(txn, "y", 999)
        
        # Manually abort
        self.node1.abort(txn)
        self.node2.abort(txn)
        
        # Verify rollback
        self.assertEqual(self.node1.data["x"], 100, "Should rollback to original")
        self.assertEqual(self.node2.data["y"], 200, "Should rollback to original")


def run_all_tests():
    """Run all test suites and print results."""
    print("=" * 70)
    print("DISTRIBUTED CONCURRENCY CONTROL - COMPREHENSIVE TEST SUITE")
    print("Project: P15/1909/2022 - Michael Gatundu")
    print("Course: ICS319 - Distributed Systems")
    print("=" * 70)
    print()
    
    # Create test suite
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    
    # Add all test classes
    suite.addTests(loader.loadTestsFromTestCase(TestLockManager))
    suite.addTests(loader.loadTestsFromTestCase(TestRaceConditions))
    suite.addTests(loader.loadTestsFromTestCase(TestDeadlockDetection))
    suite.addTests(loader.loadTestsFromTestCase(TestTwoPhaseCommit))
    
    # Run tests with verbose output
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    # Print summary
    print()
    print("=" * 70)
    print("TEST SUMMARY")
    print("=" * 70)
    print(f"Tests run: {result.testsRun}")
    print(f"Successes: {result.testsRun - len(result.failures) - len(result.errors)}")
    print(f"Failures: {len(result.failures)}")
    print(f"Errors: {len(result.errors)}")
    print("=" * 70)
    
    return result.wasSuccessful()


if __name__ == "__main__":
    success = run_all_tests()
    sys.exit(0 if success else 1)
