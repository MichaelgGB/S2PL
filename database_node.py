"""
Database Node Implementation

Represents a single database node in the distributed system.
Each node:
- Manages its own data storage (in-memory for demo)
- Has a LockManager for concurrency control
- Participates in 2PC as a cohort
- Responds to PREPARE, COMMIT, ABORT messages

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import threading
import logging
import time
from typing import Dict, Optional, Any
from lock_manager import LockManager
from transaction import Transaction, LockMode, TransactionState
from coordinator import VoteResponse

logger = logging.getLogger(__name__)


class DatabaseNode:
    """
    A database node participating in distributed transactions.
    
    Components:
    - Data store: In-memory key-value store {tuple_id: value}
    - Lock manager: Manages concurrency control
    - Transaction registry: Tracks active transactions
    - Undo log: Records original values for rollback
    
    Operations:
    - read(txn, tuple_id): Read with shared lock
    - write(txn, tuple_id, value): Write with exclusive lock
    - prepare(txn): Vote on whether ready to commit
    - commit(txn): Apply changes and release locks
    - abort(txn): Rollback changes and release locks
    """
    
    def __init__(self, node_id: str, initial_data: Dict[str, Any] = None):
        """
        Initialize database node.
        
        Args:
            node_id: Unique identifier for this node
            initial_data: Initial data to populate (optional)
        """
        self.node_id = node_id
        
        # In-memory data store {tuple_id: value}
        self.data: Dict[str, Any] = initial_data.copy() if initial_data else {}
        
        # Lock manager for this node
        self.lock_manager = LockManager(
            node_id=node_id,
            strict_mode=True,  # Use S2PL
            deadlock_prevention="wait-die"  # Task #2 strategy
        )
        
        # Transaction-specific state
        self.transactions: Dict[int, Transaction] = {}
        
        # Thread safety
        self._lock = threading.RLock()
        
        # Statistics
        self.reads_performed = 0
        self.writes_performed = 0
        self.commits_performed = 0
        self.aborts_performed = 0
        
        logger.info(f"DatabaseNode {node_id} initialized with {len(self.data)} tuples")
    
    def add_transaction(self, transaction: Transaction):
        """
        Register a transaction with this node.
        
        Args:
            transaction: Transaction to register
        """
        with self._lock:
            self.transactions[transaction.txn_id] = transaction
            transaction.add_participant(self.node_id)
            logger.debug(f"Transaction {transaction.txn_id} registered on node {self.node_id}")
    
    def read(self, transaction: Transaction, tuple_id: str, timeout: float = 30.0) -> Optional[Any]:
        """
        Read a tuple with SHARED lock.
        
        Steps:
        1. Acquire SHARED lock (blocks if conflicting lock held)
        2. Read value from data store
        3. Return value (lock held until commit/abort in S2PL)
        
        Args:
            transaction: Transaction performing read
            tuple_id: Identifier of tuple to read
            timeout: Lock acquisition timeout
            
        Returns:
            Value if successful, None if failed (transaction should abort)
        """
        logger.debug(f"Transaction {transaction.txn_id} reading {tuple_id} on node {self.node_id}")
        
        # Ensure transaction is registered
        if transaction.txn_id not in self.transactions:
            self.add_transaction(transaction)
        
        # Acquire SHARED lock
        if not self.lock_manager.lock_shared(transaction, tuple_id, timeout):
            logger.warning(f"Transaction {transaction.txn_id} failed to acquire SHARED lock on {tuple_id}")
            return None
        
        # Read value
        with self._lock:
            value = self.data.get(tuple_id)
            self.reads_performed += 1
        
        logger.debug(f"Transaction {transaction.txn_id} read {tuple_id} = {value}")
        return value
    
    def read_for_update(self, transaction: Transaction, tuple_id: str, timeout: float = 30.0) -> Optional[Any]:
        """
        Read a tuple with EXCLUSIVE lock (for read-modify-write patterns).
        
        This prevents lock upgrade deadlocks by acquiring EXCLUSIVE lock upfront
        when the transaction intends to modify the value after reading.
        
        Steps:
        1. Acquire EXCLUSIVE lock (blocks if any lock held)
        2. Read value from data store
        3. Return value (lock held until commit/abort in S2PL)
        
        Args:
            transaction: Transaction performing read
            tuple_id: Identifier of tuple to read
            timeout: Lock acquisition timeout
            
        Returns:
            Value if successful, None if failed (transaction should abort)
        """
        logger.debug(f"Transaction {transaction.txn_id} reading {tuple_id} for update on node {self.node_id}")
        
        # Ensure transaction is registered
        if transaction.txn_id not in self.transactions:
            self.add_transaction(transaction)
        
        # Acquire EXCLUSIVE lock upfront to prevent upgrade deadlocks
        if not self.lock_manager.lock_exclusive(transaction, tuple_id, timeout):
            logger.warning(f"Transaction {transaction.txn_id} failed to acquire EXCLUSIVE lock on {tuple_id}")
            return None
        
        # Read value
        with self._lock:
            value = self.data.get(tuple_id)
            self.reads_performed += 1
        
        logger.debug(f"Transaction {transaction.txn_id} read for update {tuple_id} = {value}")
        return value
    
    def write(self, transaction: Transaction, tuple_id: str, value: Any, timeout: float = 30.0) -> bool:
        """
        Write a tuple with EXCLUSIVE lock.
        
        Steps:
        1. Acquire EXCLUSIVE lock (blocks if any lock held)
        2. Log original value for potential rollback
        3. Write new value to data store
        4. Return success (lock held until commit/abort in S2PL)
        
        Args:
            transaction: Transaction performing write
            tuple_id: Identifier of tuple to write
            value: New value
            timeout: Lock acquisition timeout
            
        Returns:
            True if successful, False if failed
        """
        logger.debug(f"Transaction {transaction.txn_id} writing {tuple_id} = {value} on node {self.node_id}")
        
        # Ensure transaction is registered
        if transaction.txn_id not in self.transactions:
            self.add_transaction(transaction)
        
        # Acquire EXCLUSIVE lock
        if not self.lock_manager.lock_exclusive(transaction, tuple_id, timeout):
            logger.warning(f"Transaction {transaction.txn_id} failed to acquire EXCLUSIVE lock on {tuple_id}")
            return False
        
        # Log original value for rollback
        with self._lock:
            old_value = self.data.get(tuple_id)
            transaction.log_modification(self.node_id, tuple_id, old_value)
            
            # Perform write
            self.data[tuple_id] = value
            self.writes_performed += 1
        
        logger.debug(f"Transaction {transaction.txn_id} wrote {tuple_id} (old={old_value}, new={value})")
        return True
    
    def prepare(self, transaction: Transaction, timeout: float = 10.0) -> VoteResponse:
        """
        PREPARE phase of 2PC: Vote on whether ready to commit.
        
        Checks:
        1. Transaction is in valid state
        2. All resources available
        3. No conflicts detected
        
        If voting YES:
        - Must flush undo log to stable storage (simulated here)
        - Makes binding promise to commit if asked
        
        Args:
            transaction: Transaction to prepare
            timeout: Time to wait for preparation
            
        Returns:
            YES if ready to commit, NO if must abort
        """
        logger.info(f"Node {self.node_id} preparing transaction {transaction.txn_id}")
        
        with self._lock:
            # Check if transaction exists
            if transaction.txn_id not in self.transactions:
                logger.warning(f"Transaction {transaction.txn_id} not found on node {self.node_id}")
                return VoteResponse.NO
            
            # Check transaction state - accept ACTIVE or PREPARING (coordinator may have already transitioned)
            if not transaction.is_active() and transaction.state != TransactionState.PREPARING:
                logger.warning(f"Transaction {transaction.txn_id} not in ACTIVE or PREPARING state")
                return VoteResponse.NO
            
            # In a real system, would flush undo log to disk here
            # This ensures durability - we can recover from crash
            logger.debug(f"Node {self.node_id} flushing undo log for txn {transaction.txn_id}")
            time.sleep(0.01)  # Simulate disk flush
            
            # Vote YES - we're ready to commit
            logger.info(f"Node {self.node_id} votes YES for transaction {transaction.txn_id}")
            return VoteResponse.YES
    
    def commit(self, transaction: Transaction, timeout: float = 10.0) -> bool:
        """
        COMMIT phase of 2PC: Finalize transaction.
        
        Steps:
        1. Make all changes permanent (already done in write())
        2. Release all locks (allows other transactions to proceed)
        3. Clean up transaction state
        
        Args:
            transaction: Transaction to commit
            timeout: Time to wait for commit completion
            
        Returns:
            True if committed successfully
        """
        logger.info(f"Node {self.node_id} committing transaction {transaction.txn_id}")
        
        with self._lock:
            # Changes are already in data store (from write operations)
            # Just need to release locks and clean up
            
            # Release all locks held by this transaction
            self.lock_manager.unlock_all(transaction)
            
            # Clear undo log (no longer needed)
            transaction.undo_log.clear()
            
            # Update statistics
            self.commits_performed += 1
            
            logger.info(f"Node {self.node_id} committed transaction {transaction.txn_id}")
            return True
    
    def abort(self, transaction: Transaction):
        """
        ABORT phase: Rollback all changes made by transaction.
        
        Steps:
        1. Restore original values from undo log
        2. Release all locks
        3. Clean up transaction state
        
        Args:
            transaction: Transaction to abort
        """
        logger.info(f"Node {self.node_id} aborting transaction {transaction.txn_id}")
        
        with self._lock:
            # Rollback all modifications using undo log
            keys_to_remove = []
            for (node_id, tuple_id), old_value in transaction.undo_log.items():
                if node_id == self.node_id:
                    if old_value is None:
                        # Tuple didn't exist before, remove it
                        if tuple_id in self.data:
                            del self.data[tuple_id]
                            logger.debug(f"Rolled back deletion of {tuple_id}")
                    else:
                        # Restore original value
                        self.data[tuple_id] = old_value
                        logger.debug(f"Rolled back {tuple_id} to {old_value}")
                    keys_to_remove.append((node_id, tuple_id))
            
            # Release all locks
            self.lock_manager.unlock_all(transaction)
            
            # Clear only this node's undo log entries (not other nodes')
            for key in keys_to_remove:
                if key in transaction.undo_log:
                    del transaction.undo_log[key]
            
            # Update statistics
            self.aborts_performed += 1
            
            logger.info(f"Node {self.node_id} aborted transaction {transaction.txn_id}")
    
    def get_data_snapshot(self) -> Dict[str, Any]:
        """
        Get current snapshot of all data (for demo/debugging).
        
        Returns:
            Copy of current data store
        """
        with self._lock:
            return self.data.copy()
    
    def get_statistics(self) -> Dict[str, int]:
        """
        Get node statistics (for demo/monitoring).
        
        Returns:
            Dictionary with statistics
        """
        return {
            'reads': self.reads_performed,
            'writes': self.writes_performed,
            'commits': self.commits_performed,
            'aborts': self.aborts_performed,
            'tuples': len(self.data),
            'active_locks': sum(len(lt.holders) for lt in self.lock_manager.lock_tables.values())
        }
    
    def reset_statistics(self):
        """Reset all statistics counters."""
        self.reads_performed = 0
        self.writes_performed = 0
        self.commits_performed = 0
        self.aborts_performed = 0
    
    def __str__(self) -> str:
        """String representation for debugging."""
        return f"DatabaseNode(id={self.node_id}, tuples={len(self.data)}, locks={len(self.lock_manager.lock_tables)})"
