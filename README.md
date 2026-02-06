# Distributed Concurrency Control System

**Project:** P15/1909/2022  
**Student:** Michael Gatundu  
**Course:** ICS319 - Distributed Systems  
**Institution:** University of Nairobi, School of Computing and Informatics

---

## Project Overview

This project implements a complete distributed database system with robust concurrency control, deadlock detection, and atomic distributed transactions.

### Core Features (Project Tasks)

✅ **Task #1: Lock Manager** - Tuple-level S2PL implementation  
✅ **Task #2: Deadlock Prevention** - Wait-Die algorithm  
✅ **Task #3: Deadlock Detection** - DFS-based cycle detection  
✅ **Two-Phase Commit** - Distributed transaction coordination  
✅ **Race Condition Prevention** - Lost updates, dirty reads, phantom reads  

---

## Quick Start

### 1. Setup (No Installation Required!)

```bash
# Navigate to project directory
cd distributed-concurrency-control/

# Verify Python version (requires 3.8+)
python3 --version
```

### 2. Run Tests

```bash
# Run complete test suite
python3 tests/test_all.py
```

Expected: All 11 tests pass ✓

### 3. Run Interactive Demo

```bash
# Launch demonstration system
python3 demo/demo_scenarios.py
```

This runs 4 comprehensive demos showing all project features.

---

## Demo System for Professor

The demo is designed for live presentation with interactive pauses.

### Demo Contents

**Demo 1: Lost Update Prevention (3 min)**
- Banking scenario with concurrent deposit/withdrawal
- Shows S2PL preventing race conditions
- Visual lock acquisition and serialization

**Demo 2: Deadlock Detection (4 min)**
- Creates T1→T2→T1 deadlock cycle
- Displays Wait-For Graph
- Shows automatic detection and resolution

**Demo 3: Two-Phase Commit (3 min)**
- Distributed bank transfer across 3 nodes
- PREPARE and COMMIT phases visualized
- Demonstrates atomic commitment

**Demo 4: Stress Test (2 min)**
- 10 concurrent transactions
- Performance metrics and statistics
- System behavior under high load

### Running the Demo

```bash
python3 demo/demo_scenarios.py
```

**Tips:**
- Maximize terminal for best visuals
- Demo pauses between sections
- Colored output shows events:
  - ✓ Green = Success
  - ⚠ Yellow = Waiting/Warning  
  - ℹ Blue = Information
  - ✗ Red = Error/Abort

---

## Project Structure

```
distributed-concurrency-control/
├── src/                      # Core implementation
│   ├── transaction.py        # Transaction state management
│   ├── lock_manager.py       # Task 1: S2PL lock manager
│   ├── deadlock_detector.py  # Task 3: Deadlock detection
│   ├── coordinator.py        # 2PC coordinator
│   └── database_node.py      # Database node
├── tests/
│   └── test_all.py          # Comprehensive test suite
├── demo/
│   └── demo_scenarios.py    # Interactive demonstrations
├── requirements.txt         # Dependencies (stdlib only)
└── README.md               # This file
```

---

## Implementation Highlights

### Lock Manager (Task #1)

**Features:**
- Shared and exclusive locks with compatibility matrix
- Lock upgrade (SHARED → EXCLUSIVE)
- S2PL: holds all locks until commit/abort
- Wait queue for blocked transactions

**Example:**
```python
lock_manager = LockManager("node1", strict_mode=True)

# Acquire locks
lock_manager.lock_shared(txn, "tuple1")
lock_manager.lock_exclusive(txn, "tuple2")

# S2PL: locks held until...
lock_manager.unlock_all(txn)  # Release all at once
```

### Deadlock Detection (Task #3)

**Algorithm:**
1. Build global Wait-For Graph from all nodes
2. Run deterministic DFS (explores lowest ID first)
3. Detect cycles in WFG
4. Abort youngest transaction in cycle

**Key Code:**
```python
detector = DeadlockDetector(lock_managers)
detector.start()  # Background thread

# Runs every 2 seconds:
wfg = detector._build_global_wfg()
cycles = detector._detect_cycles(wfg)
if cycles:
    detector._resolve_deadlocks(cycles)
```

### Two-Phase Commit

**Protocol:**
```
PHASE 1: PREPARE
Coordinator → All Participants: "Can you commit?"
Participants → Coordinator: "YES" or "NO"

PHASE 2: DECISION
If all YES: Coordinator → All: "COMMIT"
If any NO:  Coordinator → All: "ABORT"
```

**Guarantees:**
- Atomicity: All commit or all abort
- Durability: Changes survive crashes
- No partial commits

---

## Testing

### Test Suite

Runs 11 comprehensive tests covering:

1. **Lock Manager Tests** (4 tests)
   - Shared lock compatibility
   - Exclusive lock blocking
   - Lock upgrades
   - S2PL lock retention

2. **Race Condition Tests** (2 tests)
   - Lost update prevention
   - Dirty read prevention

3. **Deadlock Detection Tests** (3 tests)
   - Cycle detection
   - No false positives
   - Deterministic algorithm

4. **2PC Tests** (2 tests)
   - Successful distributed commit
   - Distributed rollback

### Running Tests

```bash
python3 tests/test_all.py
```

### Expected Output

```
======================================================================
DISTRIBUTED CONCURRENCY CONTROL - COMPREHENSIVE TEST SUITE
======================================================================

test_shared_lock_compatibility ... ok
test_exclusive_lock_blocks ... ok
test_lost_update_prevention ... ok
...

----------------------------------------------------------------------
Ran 11 tests in 2.456s

OK

======================================================================
TEST SUMMARY
======================================================================
Tests run: 11
Successes: 11
Failures: 0
Errors: 0
======================================================================
```

---

## Code Documentation

Every file includes extensive comments explaining:

- **What** the code does
- **Why** design decisions were made  
- **How** algorithms work
- **Edge cases** and error handling

### Example Comment Style

```python
def lock_shared(self, transaction: Transaction, tuple_id: str) -> bool:
    """
    Acquire SHARED (read) lock on tuple.
    
    Multiple transactions can hold SHARED locks simultaneously,
    enabling concurrent reads while preventing dirty reads.
    
    Args:
        transaction: Transaction requesting lock
        tuple_id: Identifier of tuple to lock
        
    Returns:
        True if lock acquired, False if transaction aborted
        
    Implementation:
    1. Check compatibility with existing locks
    2. If compatible: grant immediately
    3. If not: add to wait queue and block
    4. Apply deadlock prevention (wait-die)
    """
```

---

## Troubleshooting

### Common Issues

**1. ImportError when running tests/demo**

```bash
# Solution: Run from project root
cd distributed-concurrency-control/
python3 tests/test_all.py
```

**2. Tests timeout**

- Check Python version ≥ 3.8
- Verify no infinite loops in lock acquisition
- Try running individual test: `python3 -m unittest tests.test_all.TestLockManager`

**3. Demo output not colored**

- Some terminals don't support ANSI colors
- Demo still works, just less visually appealing
- Try different terminal (e.g., bash, zsh)

### Debug Mode

Enable detailed logging:

```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

Shows:
- Every lock acquisition/release
- Transaction state transitions
- Deadlock detection runs
- 2PC protocol messages

---

## Performance Characteristics

### Lock Manager
- **Lock grant:** O(1)
- **Lock wait:** O(n) where n = wait queue
- **Space:** O(T × L) where T = txns, L = tuples

### Deadlock Detector
- **Detection:** O(N × E) where N = nodes, E = edges
- **Interval:** 2 seconds (configurable)
- **Resolution:** O(C) where C = cycle length

### 2PC
- **Messages:** 2N where N = participants
- **Latency:** 2 × network RTT
- **Blocking:** Yes (coordinator failure)

---

## Academic Integrity Note

This implementation is original work for ICS319 coursework.

Key concepts learned:
- Concurrency control theory
- Deadlock detection algorithms
- Distributed transaction protocols
- Race condition prevention

References:
- Course materials (ICS319)
- Gray, J. N. (1978). "Transaction management"
- CMU 15-445 course materials

---

## Contact

**Student:** Michael Gatundu  
**Registration:** P15/1909/2022  
**Course:** ICS319 - Distributed Systems  
**Institution:** University of Nairobi

---

## Quick Command Reference

```bash
# Run all tests
python3 tests/test_all.py

# Run interactive demo
python3 demo/demo_scenarios.py

# Run single test class
python3 -m unittest tests.test_all.TestLockManager

# Enable debug logging (edit demo file)
# Change: logging.basicConfig(level=logging.DEBUG)
```

---

*Last Updated: February 2025*
*Total Implementation: ~2000 lines of fully commented Python code*
