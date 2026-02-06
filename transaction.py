"""
Transaction State Management Module

This module defines the Transaction class which represents a distributed transaction
with complete state tracking for S2PL and 2PC protocols.

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

from enum import Enum
from typing import Set, Dict, Optional
from datetime import datetime
import threading


class TransactionState(Enum):
    """
    Enumeration of all possible transaction states in a distributed system.
    
    States follow the 2PC protocol lifecycle:
    - ACTIVE: Transaction is executing operations
    - PREPARING: Coordinator has sent PREPARE message
    - PREPARED: Node has voted YES and is ready to commit
    - COMMITTING: Coordinator has sent COMMIT message
    - COMMITTED: Transaction successfully completed
    - ABORTING: Transaction is being rolled back
    - ABORTED: Transaction has been rolled back
    """
    ACTIVE = "ACTIVE"
    PREPARING = "PREPARING"
    PREPARED = "PREPARED"
    COMMITTING = "COMMITTING"
    COMMITTED = "COMMITTED"
    ABORTING = "ABORTING"
    ABORTED = "ABORTED"


class LockMode(Enum):
    """
    Lock modes for concurrency control.
    
    - SHARED: Read lock, multiple transactions can hold simultaneously
    - EXCLUSIVE: Write lock, only one transaction can hold at a time
    """
    SHARED = "SHARED"
    EXCLUSIVE = "EXCLUSIVE"


class Transaction:
    """
    Represents a distributed transaction with full state tracking.
    
    Key Responsibilities:
    1. Track transaction lifecycle state (ACTIVE -> COMMITTED/ABORTED)
    2. Maintain list of locks held (for S2PL unlock-at-end policy)
    3. Record modified tuples for rollback capability
    4. Track participating database nodes
    5. Provide timestamp for deadlock detection (youngest transaction aborted)
    
    Thread Safety:
    All operations are protected by an internal lock to ensure thread-safe
    state transitions in a multi-threaded environment.
    """
    
    def __init__(self, txn_id: int, coordinator_id: str = None):
        """
        Initialize a new transaction.
        
        Args:
            txn_id: Unique transaction identifier (used for deadlock detection ordering)
            coordinator_id: Optional ID of the coordinating node
        """
        self.txn_id = txn_id
        self.coordinator_id = coordinator_id
        self.state = TransactionState.ACTIVE
        
        # Timestamp for determining transaction age (used in deadlock resolution)
        # Younger transactions (higher timestamp) are aborted first
        self.timestamp = datetime.now()
        
        # Thread safety lock - protects all state modifications
        self._lock = threading.RLock()  # Reentrant lock allows same thread to acquire multiple times
        
        # Locks held by this transaction: {(node_id, tuple_id): LockMode}
        # In S2PL, these are held until commit/abort
        self.locks_held: Dict[tuple, LockMode] = {}
        
        # Participating nodes in this distributed transaction
        # Used by coordinator to send PREPARE/COMMIT/ABORT messages
        self.participants: Set[str] = set()
        
        # Modified data for rollback: {(node_id, tuple_id): original_value}
        # Enables UNDO operation if transaction aborts
        self.undo_log: Dict[tuple, any] = {}
        
        # Wait-for dependency tracking (for deadlock detection)
        # If this transaction is waiting for another, store that txn_id here
        self.waiting_for: Optional[int] = None
    
    def add_lock(self, node_id: str, tuple_id: str, lock_mode: LockMode):
        """
        Record that this transaction has acquired a lock.
        
        Args:
            node_id: Database node identifier
            tuple_id: Tuple (row) identifier
            lock_mode: SHARED or EXCLUSIVE
        """
        with self._lock:
            self.locks_held[(node_id, tuple_id)] = lock_mode
    
    def release_all_locks(self) -> Dict[tuple, LockMode]:
        """
        Release all locks held by this transaction.
        
        Called during COMMIT or ABORT phase to implement S2PL's
        "hold locks until end" policy.
        
        Returns:
            Dictionary of released locks for processing by lock manager
        """
        with self._lock:
            released = self.locks_held.copy()
            self.locks_held.clear()
            self.waiting_for = None
            return released
    
    def log_modification(self, node_id: str, tuple_id: str, old_value: any):
        """
        Record original value before modification for potential rollback.
        
        Args:
            node_id: Database node identifier
            tuple_id: Tuple identifier
            old_value: Original value before modification
        """
        with self._lock:
            key = (node_id, tuple_id)
            # Only log the first modification (original value)
            if key not in self.undo_log:
                self.undo_log[key] = old_value
    
    def add_participant(self, node_id: str):
        """
        Add a database node as a participant in this distributed transaction.
        
        Args:
            node_id: Database node identifier
        """
        with self._lock:
            self.participants.add(node_id)
    
    def transition_state(self, new_state: TransactionState) -> bool:
        """
        Attempt to transition transaction to a new state.
        
        Enforces valid state transitions according to 2PC protocol:
        - ACTIVE can go to PREPARING or ABORTING
        - PREPARING can go to PREPARED or ABORTING
        - PREPARED can go to COMMITTING or ABORTING
        - COMMITTING can only go to COMMITTED
        - ABORTING can only go to ABORTED
        
        Args:
            new_state: Target state
            
        Returns:
            True if transition was valid and completed, False otherwise
        """
        with self._lock:
            current = self.state
            
            # Define valid state transitions
            valid_transitions = {
                TransactionState.ACTIVE: {TransactionState.PREPARING, TransactionState.ABORTING},
                TransactionState.PREPARING: {TransactionState.PREPARED, TransactionState.ABORTING},
                TransactionState.PREPARED: {TransactionState.COMMITTING, TransactionState.ABORTING},
                TransactionState.COMMITTING: {TransactionState.COMMITTED},
                TransactionState.ABORTING: {TransactionState.ABORTED},
                TransactionState.COMMITTED: set(),  # Terminal state
                TransactionState.ABORTED: set()     # Terminal state
            }
            
            if new_state in valid_transitions.get(current, set()):
                self.state = new_state
                return True
            
            return False
    
    def is_active(self) -> bool:
        """Check if transaction is in ACTIVE state."""
        with self._lock:
            return self.state == TransactionState.ACTIVE
    
    def is_committed(self) -> bool:
        """Check if transaction has been committed."""
        with self._lock:
            return self.state == TransactionState.COMMITTED
    
    def is_aborted(self) -> bool:
        """Check if transaction has been aborted."""
        with self._lock:
            return self.state == TransactionState.ABORTED
    
    def __str__(self) -> str:
        """String representation for logging and debugging."""
        return f"Transaction(id={self.txn_id}, state={self.state.value}, locks={len(self.locks_held)})"
    
    def __repr__(self) -> str:
        return self.__str__()
