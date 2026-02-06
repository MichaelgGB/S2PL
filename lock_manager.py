"""
Lock Manager Implementation - Task #1

This module implements tuple-level locking with support for both:
- Two-Phase Locking (2PL): Locks can be released during transaction
- Strict Two-Phase Locking (S2PL): All locks held until commit/abort

The lock manager prevents race conditions including:
- Lost updates: Two transactions modifying same data
- Dirty reads: Reading uncommitted changes
- Unrepeatable reads: Same read returns different values
- Phantom reads: Query results change between executions

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import threading
from typing import Dict, Set, Optional, Tuple
from collections import defaultdict
import logging
from transaction import Transaction, LockMode, TransactionState

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class LockRequest:
    """
    Represents a pending lock request from a transaction.
    
    Used to queue transactions waiting for locks, enabling proper
    FIFO ordering and deadlock detection.
    """
    
    def __init__(self, transaction: Transaction, lock_mode: LockMode):
        self.transaction = transaction
        self.lock_mode = lock_mode
        self.event = threading.Event()  # Used to notify when lock is granted
        self.granted = False
        self.aborted = False


class LockTable:
    """
    Lock table for a specific tuple (data item).
    
    Manages:
    - Current lock holders (transactions holding SHARED or EXCLUSIVE locks)
    - Queue of waiting transactions
    - Lock compatibility matrix
    """
    
    def __init__(self, tuple_id: str):
        self.tuple_id = tuple_id
        
        # Current lock holders: {txn_id: LockMode}
        self.holders: Dict[int, LockMode] = {}
        
        # Queue of waiting lock requests
        self.wait_queue: list[LockRequest] = []
        
        # Thread safety
        self._lock = threading.RLock()
    
    def is_compatible(self, requested_mode: LockMode) -> bool:
        """
        Check if requested lock is compatible with current lock holders.
        
        Compatibility Matrix:
                    | SHARED | EXCLUSIVE |
        ------------|--------|-----------|
        SHARED      |  YES   |    NO     |
        EXCLUSIVE   |  NO    |    NO     |
        
        Multiple SHARED locks can coexist (read-read compatible)
        EXCLUSIVE locks conflict with everything (write requires isolation)
        
        Args:
            requested_mode: The lock mode being requested
            
        Returns:
            True if compatible, False if would conflict
        """
        with self._lock:
            if not self.holders:
                return True
            
            if requested_mode == LockMode.SHARED:
                # SHARED is compatible only if all current holders are SHARED
                return all(mode == LockMode.SHARED for mode in self.holders.values())
            else:  # EXCLUSIVE
                # EXCLUSIVE is never compatible with any existing lock
                return False
    
    def grant_lock(self, transaction: Transaction, lock_mode: LockMode) -> bool:
        """
        Grant lock immediately if compatible, otherwise add to wait queue.
        
        Args:
            transaction: Transaction requesting the lock
            lock_mode: SHARED or EXCLUSIVE
            
        Returns:
            True if granted immediately, False if queued
        """
        with self._lock:
            # Check if transaction already holds this lock
            if transaction.txn_id in self.holders:
                current_mode = self.holders[transaction.txn_id]
                
                # Lock upgrade: SHARED -> EXCLUSIVE
                if current_mode == LockMode.SHARED and lock_mode == LockMode.EXCLUSIVE:
                    # Can only upgrade if we're the only holder
                    if len(self.holders) == 1:
                        self.holders[transaction.txn_id] = LockMode.EXCLUSIVE
                        logger.info(f"Transaction {transaction.txn_id} upgraded lock on {self.tuple_id}")
                        return True
                    else:
                        # Must wait for other SHARED locks to release
                        logger.info(f"Transaction {transaction.txn_id} waiting to upgrade lock on {self.tuple_id}")
                        return False
                else:
                    # Already have sufficient lock
                    return True
            
            # Check compatibility with current holders
            if self.is_compatible(lock_mode):
                self.holders[transaction.txn_id] = lock_mode
                logger.info(f"Transaction {transaction.txn_id} granted {lock_mode.value} lock on {self.tuple_id}")
                return True
            else:
                # Not compatible - must wait
                logger.info(f"Transaction {transaction.txn_id} blocked on {self.tuple_id}, waiting for: {list(self.holders.keys())}")
                return False
    
    def release_lock(self, txn_id: int):
        """
        Release lock held by transaction.
        
        After releasing, checks wait queue and grants locks to compatible
        waiting transactions (implements fair queuing).
        
        Args:
            txn_id: Transaction identifier
        """
        with self._lock:
            if txn_id in self.holders:
                mode = self.holders[txn_id]
                del self.holders[txn_id]
                logger.info(f"Transaction {txn_id} released {mode.value} lock on {self.tuple_id}")
                
                # Try to grant locks to waiting transactions
                self._process_wait_queue()
    
    def _process_wait_queue(self):
        """
        Process wait queue and grant compatible locks.
        
        Called after a lock release to wake up waiting transactions.
        Uses FIFO ordering to prevent starvation.
        """
        with self._lock:
            granted_any = False
            remaining_queue = []
            
            for request in self.wait_queue:
                if request.aborted:
                    continue  # Skip aborted transactions
                
                if self.is_compatible(request.lock_mode):
                    # Grant the lock
                    self.holders[request.transaction.txn_id] = request.lock_mode
                    request.granted = True
                    request.event.set()  # Wake up the waiting thread
                    granted_any = True
                    logger.info(f"Granted queued {request.lock_mode.value} lock on {self.tuple_id} to txn {request.transaction.txn_id}")
                else:
                    # Still not compatible, keep in queue
                    remaining_queue.append(request)
            
            self.wait_queue = remaining_queue


class LockManager:
    """
    Centralized lock manager for a database node.
    
    Implements Task #1 requirements:
    - LockShared(transaction, tuple_id): Acquire shared lock
    - LockExclusive(transaction, tuple_id): Acquire exclusive lock
    - UnlockTuple(transaction, tuple_id): Release specific lock (2PL mode)
    - UnlockAll(transaction): Release all locks (S2PL mode)
    
    Key Features:
    - Tuple-level granularity (row-level locking)
    - Support for both 2PL and S2PL protocols
    - Deadlock prevention through wait-die or wound-wait (Task #2)
    - Integration with deadlock detector (Task #3)
    """
    
    def __init__(self, node_id: str, strict_mode: bool = True, 
                 deadlock_prevention: str = "wait-die"):
        """
        Initialize lock manager.
        
        Args:
            node_id: Identifier for this database node
            strict_mode: True for S2PL (hold all locks until end),
                        False for 2PL (can release early)
            deadlock_prevention: "wait-die" or "wound-wait" strategy
        """
        self.node_id = node_id
        self.strict_mode = strict_mode
        self.deadlock_prevention = deadlock_prevention
        
        # Lock tables: {tuple_id: LockTable}
        self.lock_tables: Dict[str, LockTable] = {}
        
        # Transaction registry: {txn_id: Transaction}
        self.transactions: Dict[int, Transaction] = {}
        
        # Wait-for graph edges for deadlock detection: {waiting_txn: blocked_by_txn}
        self.wait_for_edges: Dict[int, Set[int]] = defaultdict(set)
        
        # Global lock for manager operations
        self._manager_lock = threading.RLock()
        
        logger.info(f"LockManager initialized for node {node_id} in {'S2PL' if strict_mode else '2PL'} mode")
    
    def _get_lock_table(self, tuple_id: str) -> LockTable:
        """Get or create lock table for a tuple."""
        with self._manager_lock:
            if tuple_id not in self.lock_tables:
                self.lock_tables[tuple_id] = LockTable(tuple_id)
            return self.lock_tables[tuple_id]
    
    def _should_wait(self, requesting_txn: Transaction, blocking_txn_id: int) -> bool:
        """
        Deadlock prevention: Decide if requesting transaction should wait.
        
        Wait-Die (Non-preemptive):
        - Older transaction waits for younger
        - Younger transaction dies (aborts) if blocked by older
        - Prevents deadlock by ensuring no cycle can form
        
        Wound-Wait (Preemptive):
        - Older transaction wounds (aborts) younger if blocked
        - Younger transaction waits for older
        
        Args:
            requesting_txn: Transaction trying to acquire lock
            blocking_txn_id: Transaction currently holding conflicting lock
            
        Returns:
            True if should wait, False if should abort
        """
        if self.deadlock_prevention == "none":
            return True  # Always wait (deadlock detection handles cycles)
        
        blocking_txn = self.transactions.get(blocking_txn_id)
        if not blocking_txn:
            return True
        
        if self.deadlock_prevention == "wait-die":
            # Older waits for younger, younger dies
            if requesting_txn.timestamp < blocking_txn.timestamp:
                return True  # Older transaction, can wait
            else:
                logger.info(f"WAIT-DIE: Transaction {requesting_txn.txn_id} (younger) aborted by {blocking_txn_id} (older)")
                return False  # Younger transaction, must abort
        
        elif self.deadlock_prevention == "wound-wait":
            # Older wounds younger, younger waits
            if requesting_txn.timestamp < blocking_txn.timestamp:
                # Older transaction wounds younger
                logger.info(f"WOUND-WAIT: Transaction {requesting_txn.txn_id} (older) wounds {blocking_txn_id} (younger)")
                blocking_txn.transition_state(TransactionState.ABORTING)
                return True  # Wait for wounded transaction to abort
            else:
                return True  # Younger transaction, must wait
        
        return True
    
    def lock_shared(self, transaction: Transaction, tuple_id: str, timeout: float = 30.0) -> bool:
        """
        Acquire SHARED (read) lock on tuple.
        
        Multiple transactions can hold SHARED locks simultaneously,
        enabling concurrent reads while preventing dirty reads.
        
        Args:
            transaction: Transaction requesting lock
            tuple_id: Identifier of tuple to lock
            timeout: Maximum seconds to wait (prevents indefinite blocking)
            
        Returns:
            True if lock acquired, False if transaction aborted
        """
        with self._manager_lock:
            # Register transaction if not already known
            if transaction.txn_id not in self.transactions:
                self.transactions[transaction.txn_id] = transaction
        
        lock_table = self._get_lock_table(tuple_id)
        
        # Try to grant lock immediately
        if lock_table.grant_lock(transaction, LockMode.SHARED):
            transaction.add_lock(self.node_id, tuple_id, LockMode.SHARED)
            return True
        
        # Lock not immediately available - apply deadlock prevention
        with lock_table._lock:
            blocking_txns = list(lock_table.holders.keys())
        
        for blocking_txn_id in blocking_txns:
            if not self._should_wait(transaction, blocking_txn_id):
                # Deadlock prevention says abort
                transaction.transition_state(TransactionState.ABORTING)
                return False
        
        # Queue the request and wait
        request = LockRequest(transaction, LockMode.SHARED)
        with lock_table._lock:
            lock_table.wait_queue.append(request)
            
            # Update wait-for graph
            transaction.waiting_for = list(lock_table.holders.keys())[0] if lock_table.holders else None
            if transaction.waiting_for:
                self.wait_for_edges[transaction.txn_id].add(transaction.waiting_for)
        
        # Block until lock granted or timeout
        granted = request.event.wait(timeout)
        
        # Clean up wait-for graph
        with self._manager_lock:
            if transaction.txn_id in self.wait_for_edges:
                self.wait_for_edges[transaction.txn_id].clear()
            transaction.waiting_for = None
        
        if granted and not request.aborted:
            transaction.add_lock(self.node_id, tuple_id, LockMode.SHARED)
            return True
        else:
            logger.warning(f"Transaction {transaction.txn_id} failed to acquire SHARED lock on {tuple_id}")
            transaction.transition_state(TransactionState.ABORTING)
            return False
    
    def lock_exclusive(self, transaction: Transaction, tuple_id: str, timeout: float = 30.0) -> bool:
        """
        Acquire EXCLUSIVE (write) lock on tuple.
        
        Only one transaction can hold an EXCLUSIVE lock at a time,
        ensuring isolation for write operations.
        
        Args:
            transaction: Transaction requesting lock
            tuple_id: Identifier of tuple to lock
            timeout: Maximum seconds to wait
            
        Returns:
            True if lock acquired, False if transaction aborted
        """
        with self._manager_lock:
            if transaction.txn_id not in self.transactions:
                self.transactions[transaction.txn_id] = transaction
        
        lock_table = self._get_lock_table(tuple_id)
        
        # Try to grant lock immediately
        if lock_table.grant_lock(transaction, LockMode.EXCLUSIVE):
            transaction.add_lock(self.node_id, tuple_id, LockMode.EXCLUSIVE)
            return True
        
        # Check deadlock prevention
        with lock_table._lock:
            blocking_txns = list(lock_table.holders.keys())
        
        for blocking_txn_id in blocking_txns:
            if blocking_txn_id == transaction.txn_id:
                continue  # Skip self (lock upgrade case)
            
            if not self._should_wait(transaction, blocking_txn_id):
                transaction.transition_state(TransactionState.ABORTING)
                return False
        
        # Queue and wait
        request = LockRequest(transaction, LockMode.EXCLUSIVE)
        with lock_table._lock:
            lock_table.wait_queue.append(request)
            
            # Update wait-for graph
            if lock_table.holders:
                transaction.waiting_for = list(lock_table.holders.keys())[0]
                self.wait_for_edges[transaction.txn_id].update(lock_table.holders.keys())
        
        granted = request.event.wait(timeout)
        
        with self._manager_lock:
            if transaction.txn_id in self.wait_for_edges:
                self.wait_for_edges[transaction.txn_id].clear()
            transaction.waiting_for = None
        
        if granted and not request.aborted:
            transaction.add_lock(self.node_id, tuple_id, LockMode.EXCLUSIVE)
            return True
        else:
            logger.warning(f"Transaction {transaction.txn_id} failed to acquire EXCLUSIVE lock on {tuple_id}")
            transaction.transition_state(TransactionState.ABORTING)
            return False
    
    def unlock_tuple(self, transaction: Transaction, tuple_id: str):
        """
        Release lock on specific tuple (used in non-strict 2PL mode).
        
        In S2PL mode, this should not be called - use unlock_all() instead.
        
        Args:
            transaction: Transaction releasing lock
            tuple_id: Tuple identifier
        """
        if self.strict_mode:
            logger.warning(f"unlock_tuple called in strict mode - ignoring for txn {transaction.txn_id}")
            return
        
        lock_table = self._get_lock_table(tuple_id)
        lock_table.release_lock(transaction.txn_id)
        
        # Remove from transaction's lock list
        key = (self.node_id, tuple_id)
        if key in transaction.locks_held:
            del transaction.locks_held[key]
    
    def unlock_all(self, transaction: Transaction):
        """
        Release all locks held by transaction (S2PL mode).
        
        Called during COMMIT or ABORT phase to satisfy S2PL's requirement
        that all locks are held until transaction completes.
        
        Args:
            transaction: Transaction to release locks for
        """
        logger.info(f"Releasing all locks for transaction {transaction.txn_id}")
        
        locks_to_release = transaction.release_all_locks()
        
        for (node_id, tuple_id), _ in locks_to_release.items():
            if node_id == self.node_id:
                lock_table = self._get_lock_table(tuple_id)
                lock_table.release_lock(transaction.txn_id)
        
        # Clean up wait-for graph
        with self._manager_lock:
            if transaction.txn_id in self.wait_for_edges:
                del self.wait_for_edges[transaction.txn_id]
            
            # Remove this transaction from others' wait-for sets
            for waiting_txn_id in list(self.wait_for_edges.keys()):
                self.wait_for_edges[waiting_txn_id].discard(transaction.txn_id)
    
    def get_wait_for_graph(self) -> Dict[int, Set[int]]:
        """
        Export current wait-for graph for deadlock detection.
        
        Returns:
            Dictionary mapping waiting transaction to set of blocking transactions
        """
        with self._manager_lock:
            return {k: v.copy() for k, v in self.wait_for_edges.items() if v}
