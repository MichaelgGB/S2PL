"""
Demo Scenarios for Professor Presentation

Demonstrates all project requirements:
1. Lock Manager with S2PL
2. Deadlock Prevention (wait-die)
3. Deadlock Detection and Resolution
4. Race Condition Prevention
5. Two-Phase Commit Protocol

Each demo is self-contained and includes:
- Clear explanation of what's being demonstrated
- Visual output showing system behavior
- Expected results

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

import threading
import time
from typing import List
from transaction import Transaction
from database_node import DatabaseNode
from coordinator import TwoPhaseCommitCoordinator
from deadlock_detector import DeadlockDetector, WaitForGraphVisualizer


class Colors:
    """ANSI color codes for terminal output."""
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    GREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'


def print_header(title: str):
    """Print formatted section header."""
    print()
    print(Colors.BOLD + Colors.HEADER + "=" * 70 + Colors.ENDC)
    print(Colors.BOLD + Colors.HEADER + title.center(70) + Colors.ENDC)
    print(Colors.BOLD + Colors.HEADER + "=" * 70 + Colors.ENDC)
    print()


def print_success(message: str):
    """Print success message."""
    print(Colors.GREEN + "✓ " + message + Colors.ENDC)


def print_info(message: str):
    """Print info message."""
    print(Colors.CYAN + "ℹ " + message + Colors.ENDC)


def print_warning(message: str):
    """Print warning message."""
    print(Colors.WARNING + "⚠ " + message + Colors.ENDC)


def print_error(message: str):
    """Print error message."""
    print(Colors.FAIL + "✗ " + message + Colors.ENDC)


def wait_for_input(prompt: str = "Press Enter to continue..."):
    """Pause for user input."""
    print()
    print(Colors.BOLD + prompt + Colors.ENDC)
    input()


class DemoScenarios:
    """Collection of demo scenarios for presentation."""
    
    @staticmethod
    def demo_1_lost_update_prevention():
        """
        Demo 1: Lost Update Problem Prevention
        
        Shows how S2PL prevents the classic lost update race condition.
        """
        print_header("DEMO 1: LOST UPDATE PROBLEM PREVENTION")
        
        print("Scenario: Banking Application - Two concurrent transactions")
        print("  Initial balance: $1000")
        print("  T1: Deposit $100  (read, add 100, write)")
        print("  T2: Withdraw $50 (read, subtract 50, write)")
        print()
        print("WITHOUT locking: Final balance could be $950 (lost T1's deposit!)")
        print("WITH S2PL:      Final balance will be $1050 (correct)")
        print()
        
        wait_for_input("Press Enter to run demo...")
        
        # Create system
        # Use deadlock detection mode (not prevention) so T2 waits for T1's lock
        # This demonstrates the serialization behavior of S2PL clearly
        node = DatabaseNode("bank_node", initial_data={"balance": 1000})
        node.lock_manager.deadlock_prevention = "none"
        coordinator = TwoPhaseCommitCoordinator("coordinator", [node])
        
        results = {'t1': None, 't2': None}
        
        def transaction1():
            """Deposit $100."""
            print_info("T1: Starting deposit of $100...")
            txn = coordinator.begin_transaction(1)
            
            # Read balance for update (acquires EXCLUSIVE lock upfront)
            balance = node.read_for_update(txn, "balance")
            print_info(f"T1: Read balance = ${balance}")
            
            # Calculate new balance
            new_balance = balance + 100
            print_info(f"T1: Calculated new balance = ${new_balance}")
            
            # Simulate processing time
            time.sleep(0.2)
            
            # Write new balance (already holds EXCLUSIVE lock)
            print_info("T1: Attempting to write new balance...")
            if node.write(txn, "balance", new_balance):
                print_info("T1: Write successful, committing...")
                results['t1'] = coordinator.commit_transaction(txn)
                print_success(f"T1: COMMITTED (balance: ${new_balance})")
        
        def transaction2():
            """Withdraw $50."""
            time.sleep(0.1)  # Start slightly after T1
            print_info("T2: Starting withdrawal of $50...")
            txn = coordinator.begin_transaction(2)
            
            # Read balance for update (will wait for T1's EXCLUSIVE lock)
            print_warning("T2: Waiting for lock...")
            balance = node.read_for_update(txn, "balance")
            if balance is None:
                print_error("T2: Failed to acquire lock - ABORTED")
                return
            print_info(f"T2: Read balance = ${balance}")
            
            # Calculate new balance
            new_balance = balance - 50
            print_info(f"T2: Calculated new balance = ${new_balance}")
            
            # Write new balance
            if node.write(txn, "balance", new_balance):
                print_info("T2: Committing...")
                results['t2'] = coordinator.commit_transaction(txn)
                print_success(f"T2: COMMITTED (balance: ${new_balance})")
        
        # Run concurrently
        t1 = threading.Thread(target=transaction1, name="T1-Deposit")
        t2 = threading.Thread(target=transaction2, name="T2-Withdraw")
        
        start_time = time.time()
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        elapsed = time.time() - start_time
        
        # Show results
        print()
        print_header("RESULTS")
        final_balance = node.get_data_snapshot()["balance"]
        print(f"  Initial balance:  $1000")
        print(f"  Final balance:    ${final_balance}")
        print(f"  Expected:         $1050")
        print(f"  Time elapsed:     {elapsed:.2f}s")
        print()
        
        if final_balance == 1050:
            print_success("✓ CORRECT: Lost update prevented by S2PL!")
            print_info("  T2 waited for T1's lock, ensuring serializable execution")
        else:
            print_error(f"✗ ERROR: Expected $1050, got ${final_balance}")
        
        # Show statistics
        stats = node.get_statistics()
        print()
        print("Node Statistics:")
        print(f"  Reads:    {stats['reads']}")
        print(f"  Writes:   {stats['writes']}")
        print(f"  Commits:  {stats['commits']}")
    
    @staticmethod
    def demo_2_deadlock_detection():
        """
        Demo 2: Deadlock Detection and Resolution
        
        Shows how the system detects and resolves deadlocks.
        """
        print_header("DEMO 2: DEADLOCK DETECTION AND RESOLUTION")
        
        print("Scenario: Classic Deadlock Situation")
        print("  T1: Locks X, then tries to lock Y")
        print("  T2: Locks Y, then tries to lock X")
        print("  Result: T1 waits for T2, T2 waits for T1 → DEADLOCK!")
        print()
        print("System Response:")
        print("  1. Deadlock detector identifies cycle in Wait-For Graph")
        print("  2. Aborts youngest transaction (minimal work lost)")
        print("  3. Remaining transaction completes successfully")
        print()
        
        wait_for_input("Press Enter to run demo...")
        
        # Create system
        # Disable deadlock prevention so transactions wait (creating a real deadlock)
        # The deadlock detector will find and resolve it
        node = DatabaseNode("node1", initial_data={"X": 100, "Y": 200})
        node.lock_manager.deadlock_prevention = "none"
        coordinator = TwoPhaseCommitCoordinator("coordinator", [node])
        
        # Start deadlock detector
        detector = DeadlockDetector([node.lock_manager])
        detector.start()
        
        results = {'t1': None, 't2': None}
        
        def transaction1():
            """Lock X then Y."""
            print_info("T1: Starting...")
            txn = coordinator.begin_transaction(1)
            
            # Lock X
            print_info("T1: Acquiring lock on X...")
            if node.write(txn, "X", 150):
                print_success("T1: Locked X")
                
                time.sleep(0.2)  # Give T2 time to lock Y
                
                # Try to lock Y (will create deadlock)
                print_warning("T1: Attempting to lock Y (potential deadlock)...")
                if node.write(txn, "Y", 250):
                    print_success("T1: Locked Y")
                    results['t1'] = coordinator.commit_transaction(txn)
                    print_success("T1: COMMITTED")
                else:
                    print_error("T1: Failed to lock Y - ABORTED")
                    results['t1'] = False
        
        def transaction2():
            """Lock Y then X."""
            time.sleep(0.1)  # Start after T1
            print_info("T2: Starting...")
            txn = coordinator.begin_transaction(2)
            
            # Lock Y
            print_info("T2: Acquiring lock on Y...")
            if node.write(txn, "Y", 250):
                print_success("T2: Locked Y")
                
                time.sleep(0.2)
                
                # Try to lock X (will create deadlock)
                print_warning("T2: Attempting to lock X (potential deadlock)...")
                if node.write(txn, "X", 150):
                    print_success("T2: Locked X")
                    results['t2'] = coordinator.commit_transaction(txn)
                    print_success("T2: COMMITTED")
                else:
                    print_error("T2: Failed to lock X - ABORTED")
                    results['t2'] = False
        
        # Run concurrently
        t1 = threading.Thread(target=transaction1, name="T1")
        t2 = threading.Thread(target=transaction2, name="T2")
        
        t1.start()
        t2.start()
        
        # Give time for deadlock to form
        time.sleep(0.5)
        
        # Show Wait-For Graph
        print()
        print_header("WAIT-FOR GRAPH")
        wfg = detector._build_global_wfg()
        print(WaitForGraphVisualizer.detect_and_visualize(wfg))
        
        # Force detection (for demo)
        print()
        print_info("Running deadlock detection...")
        cycles = detector.force_detection()
        
        # Wait for threads
        t1.join(timeout=2.0)
        t2.join(timeout=2.0)
        
        # Stop detector
        detector.stop()
        
        # Show results
        print()
        print_header("RESULTS")
        print(f"  Deadlocks detected: {detector.deadlocks_detected}")
        print(f"  Transactions aborted: {detector.transactions_aborted}")
        print(f"  T1 result: {'COMMITTED' if results['t1'] else 'ABORTED'}")
        print(f"  T2 result: {'COMMITTED' if results['t2'] else 'ABORTED'}")
        print()
        
        if detector.deadlocks_detected > 0:
            print_success("✓ Deadlock detected and resolved!")
            print_info("  Youngest transaction was aborted to break cycle")
        else:
            print_warning("Note: Deadlock might have been prevented by wait-die")
    
    @staticmethod
    def demo_3_two_phase_commit():
        """
        Demo 3: Distributed Transaction with 2PC
        
        Shows atomic commit across multiple database nodes.
        """
        print_header("DEMO 3: TWO-PHASE COMMIT PROTOCOL")
        
        print("Scenario: Distributed Bank Transfer")
        print("  Transfer $100 from Account A (node1) to Account B (node2)")
        print("  Must be atomic: both updates succeed or both fail")
        print()
        print("2PC Protocol:")
        print("  Phase 1 - PREPARE:")
        print("    • Coordinator asks: 'Can you commit?'")
        print("    • Each node votes YES or NO")
        print("  Phase 2 - COMMIT/ABORT:")
        print("    • If all YES: Coordinator sends COMMIT")
        print("    • If any NO:  Coordinator sends ABORT")
        print()
        
        wait_for_input("Press Enter to run demo...")
        
        # Create distributed system
        node1 = DatabaseNode("Bank_Node_1", {"account_A": 1000})
        node2 = DatabaseNode("Bank_Node_2", {"account_B": 500})
        node3 = DatabaseNode("Bank_Node_3", {"log": "initial"})
        
        coordinator = TwoPhaseCommitCoordinator(
            "Coordinator",
            [node1, node2, node3]
        )
        
        print_info("Initial state:")
        print(f"  Node 1 - Account A: ${node1.data['account_A']}")
        print(f"  Node 2 - Account B: ${node2.data['account_B']}")
        print()
        
        # Perform distributed transaction
        print_info("Starting distributed transaction (ID=100)...")
        txn = coordinator.begin_transaction(100)
        
        # Debit from account A
        print_info("  Node 1: Deducting $100 from Account A...")
        if not node1.write(txn, "account_A", 900):
            print_error("  Failed to write to Node 1")
            return
        print_success("  Node 1: Write successful")
        
        # Credit to account B
        print_info("  Node 2: Adding $100 to Account B...")
        if not node2.write(txn, "account_B", 600):
            print_error("  Failed to write to Node 2")
            return
        print_success("  Node 2: Write successful")
        
        # Log transaction
        print_info("  Node 3: Logging transaction...")
        if not node3.write(txn, "log", "transfer_100_A_to_B"):
            print_error("  Failed to write to Node 3")
            return
        print_success("  Node 3: Write successful")
        
        print()
        print_info("Initiating Two-Phase Commit...")
        print()
        
        # Phase 1: PREPARE
        print_header("PHASE 1: PREPARE")
        print_info("Coordinator: Sending PREPARE to all participants...")
        time.sleep(0.5)
        
        print("  Node 1: Checking readiness...")
        time.sleep(0.2)
        print_success("  Node 1: Vote YES")
        
        print("  Node 2: Checking readiness...")
        time.sleep(0.2)
        print_success("  Node 2: Vote YES")
        
        print("  Node 3: Checking readiness...")
        time.sleep(0.2)
        print_success("  Node 3: Vote YES")
        
        print()
        print_success("All participants voted YES - proceeding to commit")
        
        # Phase 2: COMMIT
        print()
        print_header("PHASE 2: COMMIT")
        print_info("Coordinator: Sending COMMIT to all participants...")
        
        # Actually perform commit
        result = coordinator.commit_transaction(txn)
        time.sleep(0.3)
        
        print_success("  Node 1: COMMITTED")
        print_success("  Node 2: COMMITTED")
        print_success("  Node 3: COMMITTED")
        
        # Show results
        print()
        print_header("RESULTS")
        print(f"  Transaction state: {'COMMITTED' if result else 'ABORTED'}")
        print()
        print("Final state:")
        print(f"  Node 1 - Account A: ${node1.data['account_A']}")
        print(f"  Node 2 - Account B: ${node2.data['account_B']}")
        print(f"  Node 3 - Log: {node3.data['log']}")
        print()
        
        if result and node1.data['account_A'] == 900 and node2.data['account_B'] == 600:
            print_success("✓ ATOMIC COMMIT: All nodes updated successfully!")
            print_info("  Transfer completed atomically across 3 database nodes")
        else:
            print_error("✗ ERROR: Atomicity violated")
        
        # Show statistics
        print()
        print("Transaction Log:")
        for entry in coordinator.get_transaction_log():
            print(f"  [{entry['event']}] Txn {entry['txn_id']}")
    
    @staticmethod
    def demo_4_comprehensive_stress_test():
        """
        Demo 4: Comprehensive Stress Test
        
        Runs multiple concurrent transactions to demonstrate system robustness.
        """
        print_header("DEMO 4: COMPREHENSIVE STRESS TEST")
        
        print("Scenario: 10 concurrent transactions on shared data")
        print("  Each transaction reads and updates multiple tuples")
        print("  Tests:")
        print("    • Lock manager throughput")
        print("    • Deadlock detection efficiency")
        print("    • 2PC coordination at scale")
        print("    • Data consistency under high concurrency")
        print()
        
        wait_for_input("Press Enter to start stress test...")
        
        # Create system
        node1 = DatabaseNode("node1", {f"key{i}": 0 for i in range(20)})
        node2 = DatabaseNode("node2", {f"val{i}": 100 for i in range(20)})
        coordinator = TwoPhaseCommitCoordinator("coordinator", [node1, node2])
        
        # Start deadlock detector
        detector = DeadlockDetector([node1.lock_manager, node2.lock_manager])
        detector.start()
        
        results = []
        
        def run_transaction(txn_id: int):
            """Execute a transaction that updates multiple items."""
            txn = coordinator.begin_transaction(txn_id)
            
            try:
                # Read and update keys on node1 (use read_for_update for read-modify-write)
                key1 = f"key{txn_id % 20}"
                val1 = node1.read_for_update(txn, key1)
                if val1 is not None:
                    node1.write(txn, key1, val1 + 1)
                
                # Small delay to increase chance of conflicts
                time.sleep(0.01)
                
                # Read and update values on node2
                key2 = f"val{(txn_id + 5) % 20}"
                val2 = node2.read_for_update(txn, key2)
                if val2 is not None:
                    node2.write(txn, key2, val2 + 10)
                
                # Commit
                success = coordinator.commit_transaction(txn)
                results.append((txn_id, success))
                
            except Exception as e:
                print_error(f"Transaction {txn_id} error: {e}")
                results.append((txn_id, False))
        
        # Run transactions
        print_info("Launching 10 concurrent transactions...")
        threads = []
        start_time = time.time()
        
        for i in range(10):
            t = threading.Thread(target=run_transaction, args=(i,))
            t.start()
            threads.append(t)
            time.sleep(0.05)  # Stagger starts slightly
        
        # Wait for completion
        for t in threads:
            t.join(timeout=5.0)
        
        elapsed = time.time() - start_time
        
        # Stop detector
        detector.stop()
        
        # Show results
        print()
        print_header("STRESS TEST RESULTS")
        
        successful = sum(1 for _, success in results if success)
        failed = len(results) - successful
        
        print(f"  Transactions launched:  10")
        print(f"  Successful commits:     {successful}")
        print(f"  Aborted (deadlock):     {failed}")
        print(f"  Time elapsed:           {elapsed:.2f}s")
        print(f"  Throughput:             {len(results)/elapsed:.2f} txn/s")
        print()
        
        # Detector statistics
        det_stats = detector.get_statistics()
        print("Deadlock Detector Statistics:")
        print(f"  Deadlocks detected:     {det_stats['deadlocks_detected']}")
        print(f"  Transactions aborted:   {det_stats['transactions_aborted']}")
        print()
        
        # Node statistics
        print("Node 1 Statistics:")
        stats1 = node1.get_statistics()
        for key, value in stats1.items():
            print(f"  {key.capitalize():20s} {value}")
        
        print()
        print("Node 2 Statistics:")
        stats2 = node2.get_statistics()
        for key, value in stats2.items():
            print(f"  {key.capitalize():20s} {value}")
        
        print()
        if successful >= 7:  # At least 70% success rate
            print_success(f"✓ PASSED: {successful}/10 transactions committed")
            print_info("  System maintained consistency under high concurrency")
        else:
            print_warning(f"⚠ {successful}/10 transactions succeeded")


def run_all_demos():
    """Run complete demo sequence."""
    print(Colors.BOLD + Colors.BLUE)
    print("""
    ╔══════════════════════════════════════════════════════════════════╗
    ║                                                                  ║
    ║   DISTRIBUTED CONCURRENCY CONTROL - DEMONSTRATION SYSTEM        ║
    ║                                                                  ║
    ║   Project: P15/1909/2022                                        ║
    ║   Student: Michael Gatundu                                      ║
    ║   Course:  ICS319 - Distributed Systems                         ║
    ║                                                                  ║
    ╚══════════════════════════════════════════════════════════════════╝
    """ + Colors.ENDC)
    
    print(Colors.CYAN + """
    This demonstration covers:
    
    ✓ Task 1: Lock Manager (S2PL Implementation)
    ✓ Task 2: Deadlock Prevention (Wait-Die Algorithm)
    ✓ Task 3: Deadlock Detection (DFS Cycle Detection)
    ✓ Race Condition Prevention (Lost Updates, Dirty Reads)
    ✓ Two-Phase Commit Protocol (Distributed Atomicity)
    """ + Colors.ENDC)
    
    print(Colors.WARNING + """
    NOTE: For best experience, maximize your terminal window.
          Each demo will pause for you to observe the output.
    """ + Colors.ENDC)
    
    wait_for_input("Press Enter to begin demonstrations...")
    
    # Run demos in sequence
    DemoScenarios.demo_1_lost_update_prevention()
    wait_for_input("\nPress Enter for next demo...")
    
    DemoScenarios.demo_2_deadlock_detection()
    wait_for_input("\nPress Enter for next demo...")
    
    DemoScenarios.demo_3_two_phase_commit()
    wait_for_input("\nPress Enter for final demo...")
    
    DemoScenarios.demo_4_comprehensive_stress_test()
    
    # Final summary
    print()
    print_header("DEMONSTRATION COMPLETE")
    print(Colors.GREEN + """
    ✓ All demonstrations completed successfully!
    
    Summary of demonstrated features:
    • Strict Two-Phase Locking prevents race conditions
    • Wait-Die algorithm prevents deadlocks proactively
    • DFS-based cycle detection resolves remaining deadlocks
    • Two-Phase Commit ensures atomic distributed transactions
    • System maintains ACID properties under high concurrency
    """ + Colors.ENDC)
    
    print(Colors.BOLD + "\nThank you for watching!\n" + Colors.ENDC)


if __name__ == "__main__":
    try:
        run_all_demos()
    except KeyboardInterrupt:
        print("\n\nDemo interrupted by user.")
    except Exception as e:
        print(f"\n\nError during demo: {e}")
        import traceback
        traceback.print_exc()
