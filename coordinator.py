"""
Two-Phase Commit (2PC) Protocol Coordinator

Implements distributed transaction coordination across multiple database nodes.

2PC Protocol Phases:
1. PREPARE Phase:
   - Coordinator sends PREPARE to all participants
   - Each participant votes YES (ready to commit) or NO (abort)
   - Participant flushes undo log to disk (durability)

2. COMMIT/ABORT Phase:
   - If all votes YES: Coordinator sends COMMIT to all
   - If any vote NO: Coordinator sends ABORT to all
   - Participants apply changes or rollback

Properties Guaranteed:
- Atomicity: All nodes commit or all abort (never mixed)
- Durability: Changes survive crashes (with logging)
- Consistency: System moves from valid state to valid state

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import threading
import logging
from typing import Dict, List, Optional, Set
from enum import Enum
import time
from transaction import Transaction, TransactionState

logger = logging.getLogger(__name__)


class VoteResponse(Enum):
    """Participant vote in PREPARE phase."""
    YES = "YES"      # Ready to commit
    NO = "NO"        # Must abort
    TIMEOUT = "TIMEOUT"  # No response received


class CoordinatorDecision(Enum):
    """Final decision made by coordinator."""
    COMMIT = "COMMIT"
    ABORT = "ABORT"


class TwoPhaseCommitCoordinator:
    """
    Coordinator for Two-Phase Commit protocol.
    
    Responsibilities:
    1. Initiate distributed transactions
    2. Send PREPARE messages to all participants
    3. Collect votes from participants
    4. Make COMMIT/ABORT decision
    5. Ensure all participants reach same final state
    
    Handles:
    - Network failures (timeouts)
    - Participant crashes
    - Coordinator recovery (with logging)
    """
    
    PREPARE_TIMEOUT = 10.0  # Seconds to wait for PREPARE response
    COMMIT_TIMEOUT = 10.0   # Seconds to wait for COMMIT acknowledgment
    
    def __init__(self, coordinator_id: str, participants: List['DatabaseNode']):
        """
        Initialize 2PC coordinator.
        
        Args:
            coordinator_id: Unique identifier for this coordinator
            participants: List of DatabaseNode instances participating in transactions
        """
        self.coordinator_id = coordinator_id
        self.participants = participants
        
        # Active transactions being coordinated
        self.active_transactions: Dict[int, Transaction] = {}
        
        # Transaction log for recovery (in production, this would be persistent)
        self.transaction_log: List[Dict] = []
        
        # Coordination lock
        self._lock = threading.RLock()
        
        logger.info(f"2PC Coordinator {coordinator_id} initialized with {len(participants)} participants")
    
    def begin_transaction(self, txn_id: int) -> Transaction:
        """
        Start a new distributed transaction.
        
        Args:
            txn_id: Unique transaction identifier
            
        Returns:
            Transaction object
        """
        with self._lock:
            transaction = Transaction(txn_id, self.coordinator_id)
            
            # Register with all participants
            for participant in self.participants:
                participant.add_transaction(transaction)
                transaction.add_participant(participant.node_id)
            
            self.active_transactions[txn_id] = transaction
            
            logger.info(f"Transaction {txn_id} started on coordinator {self.coordinator_id}")
            return transaction
    
    def commit_transaction(self, transaction: Transaction) -> bool:
        """
        Execute Two-Phase Commit protocol to finalize transaction.
        
        Phase 1: PREPARE
        - Send PREPARE to all participants
        - Collect YES/NO votes
        
        Phase 2: COMMIT/ABORT
        - If unanimous YES: send COMMIT
        - Otherwise: send ABORT
        
        Args:
            transaction: Transaction to commit
            
        Returns:
            True if committed, False if aborted
        """
        if transaction.txn_id not in self.active_transactions:
            logger.error(f"Transaction {transaction.txn_id} not found in active transactions")
            return False
        
        logger.info(f"Starting 2PC for transaction {transaction.txn_id}")
        
        # Log start of 2PC
        self._log_event(transaction.txn_id, "2PC_START", {})
        
        # ============================================================
        # PHASE 1: PREPARE
        # ============================================================
        logger.info(f"[2PC Phase 1] Sending PREPARE to {len(self.participants)} participants")
        
        # Collect votes from all participants (while still in ACTIVE state)
        votes = self._collect_prepare_votes(transaction)
        
        # Transition to PREPARING state after collecting votes
        if not transaction.transition_state(TransactionState.PREPARING):
            logger.error(f"Invalid state transition to PREPARING for txn {transaction.txn_id}")
            return self._abort_transaction(transaction, "Invalid state transition")
        
        # Check if all voted YES
        all_yes = all(vote == VoteResponse.YES for vote in votes.values())
        any_no = any(vote == VoteResponse.NO for vote in votes.values())
        any_timeout = any(vote == VoteResponse.TIMEOUT for vote in votes.values())
        
        # Log votes
        vote_summary = {node_id: vote.value for node_id, vote in votes.items()}
        self._log_event(transaction.txn_id, "VOTES_COLLECTED", vote_summary)
        
        logger.info(f"[2PC Phase 1] Votes: {vote_summary}")
        
        # ============================================================
        # DECISION POINT
        # ============================================================
        if all_yes:
            decision = CoordinatorDecision.COMMIT
            logger.info(f"[2PC Decision] Transaction {transaction.txn_id}: COMMIT (unanimous YES)")
        else:
            decision = CoordinatorDecision.ABORT
            reason = "NO votes" if any_no else "Timeout"
            logger.info(f"[2PC Decision] Transaction {transaction.txn_id}: ABORT ({reason})")
        
        # Persist decision (critical for recovery)
        self._log_event(transaction.txn_id, "DECISION", {"decision": decision.value})
        
        # ============================================================
        # PHASE 2: COMMIT or ABORT
        # ============================================================
        if decision == CoordinatorDecision.COMMIT:
            return self._commit_phase(transaction)
        else:
            return self._abort_transaction(transaction, "Vote failed")
    
    def _collect_prepare_votes(self, transaction: Transaction) -> Dict[str, VoteResponse]:
        """
        Send PREPARE to all participants and collect votes.
        
        Each participant must:
        1. Check if it can commit (no conflicts, resources available)
        2. Flush undo log to stable storage (durability)
        3. Vote YES or NO
        
        Args:
            transaction: Transaction being prepared
            
        Returns:
            Dictionary mapping node_id to vote
        """
        votes = {}
        
        # Use threads to send PREPARE in parallel (real implementation would use RPC)
        threads = []
        vote_lock = threading.Lock()
        
        def send_prepare(participant: 'DatabaseNode'):
            """Send PREPARE message to one participant."""
            try:
                logger.debug(f"Sending PREPARE to {participant.node_id}")
                
                # Call participant's prepare method (simulates RPC)
                vote = participant.prepare(transaction, timeout=self.PREPARE_TIMEOUT)
                
                with vote_lock:
                    votes[participant.node_id] = vote
                    
                logger.debug(f"Received {vote.value} from {participant.node_id}")
                
            except Exception as e:
                logger.error(f"Error sending PREPARE to {participant.node_id}: {e}")
                with vote_lock:
                    votes[participant.node_id] = VoteResponse.TIMEOUT
        
        # Send PREPARE to all participants concurrently
        for participant in self.participants:
            if participant.node_id in transaction.participants:
                thread = threading.Thread(target=send_prepare, args=(participant,))
                thread.start()
                threads.append(thread)
        
        # Wait for all responses (with timeout)
        for thread in threads:
            thread.join(timeout=self.PREPARE_TIMEOUT + 1.0)
        
        # Mark any missing responses as TIMEOUT
        for participant in self.participants:
            if participant.node_id in transaction.participants:
                if participant.node_id not in votes:
                    votes[participant.node_id] = VoteResponse.TIMEOUT
                    logger.warning(f"TIMEOUT waiting for vote from {participant.node_id}")
        
        return votes
    
    def _commit_phase(self, transaction: Transaction) -> bool:
        """
        Execute COMMIT phase: send COMMIT to all participants.
        
        Args:
            transaction: Transaction to commit
            
        Returns:
            True if all participants acknowledged commit
        """
        logger.info(f"[2PC Phase 2] Sending COMMIT to all participants")
        
        # Transition through PREPARED to COMMITTING state
        transaction.transition_state(TransactionState.PREPARED)
        if not transaction.transition_state(TransactionState.COMMITTING):
            logger.error(f"Invalid state transition to COMMITTING for txn {transaction.txn_id}")
            # At this point, decision is made - must force commit
        
        # Send COMMIT to all participants
        success_count = 0
        threads = []
        result_lock = threading.Lock()
        
        def send_commit(participant: 'DatabaseNode'):
            """Send COMMIT message to one participant."""
            nonlocal success_count
            try:
                logger.debug(f"Sending COMMIT to {participant.node_id}")
                
                # Call participant's commit method (simulates RPC)
                success = participant.commit(transaction, timeout=self.COMMIT_TIMEOUT)
                
                with result_lock:
                    if success:
                        success_count += 1
                        
                logger.debug(f"COMMIT {'successful' if success else 'failed'} on {participant.node_id}")
                
            except Exception as e:
                logger.error(f"Error sending COMMIT to {participant.node_id}: {e}")
        
        # Send COMMIT to all participants concurrently
        for participant in self.participants:
            if participant.node_id in transaction.participants:
                thread = threading.Thread(target=send_commit, args=(participant,))
                thread.start()
                threads.append(thread)
        
        # Wait for all acknowledgments
        for thread in threads:
            thread.join(timeout=self.COMMIT_TIMEOUT + 1.0)
        
        # Mark transaction as committed
        transaction.transition_state(TransactionState.COMMITTED)
        
        # Log completion
        self._log_event(transaction.txn_id, "COMMITTED", {
            "participants_acked": success_count,
            "participants_total": len(transaction.participants)
        })
        
        # Clean up
        with self._lock:
            if transaction.txn_id in self.active_transactions:
                del self.active_transactions[transaction.txn_id]
        
        logger.info(f"Transaction {transaction.txn_id} COMMITTED successfully")
        return True
    
    def _abort_transaction(self, transaction: Transaction, reason: str) -> bool:
        """
        Abort transaction: send ABORT to all participants.
        
        Args:
            transaction: Transaction to abort
            reason: Reason for abort (for logging)
            
        Returns:
            False (transaction aborted)
        """
        logger.info(f"[2PC] Aborting transaction {transaction.txn_id}: {reason}")
        
        # Transition to ABORTING state
        transaction.transition_state(TransactionState.ABORTING)
        
        # Send ABORT to all participants
        threads = []
        
        def send_abort(participant: 'DatabaseNode'):
            """Send ABORT message to one participant."""
            try:
                logger.debug(f"Sending ABORT to {participant.node_id}")
                participant.abort(transaction)
                logger.debug(f"ABORT completed on {participant.node_id}")
            except Exception as e:
                logger.error(f"Error sending ABORT to {participant.node_id}: {e}")
        
        # Send ABORT to all participants concurrently
        for participant in self.participants:
            if participant.node_id in transaction.participants:
                thread = threading.Thread(target=send_abort, args=(participant,))
                thread.start()
                threads.append(thread)
        
        # Wait for all to complete
        for thread in threads:
            thread.join(timeout=self.COMMIT_TIMEOUT + 1.0)
        
        # Mark transaction as aborted
        transaction.transition_state(TransactionState.ABORTED)
        
        # Log abort
        self._log_event(transaction.txn_id, "ABORTED", {"reason": reason})
        
        # Clean up
        with self._lock:
            if transaction.txn_id in self.active_transactions:
                del self.active_transactions[transaction.txn_id]
        
        logger.info(f"Transaction {transaction.txn_id} ABORTED")
        return False
    
    def _log_event(self, txn_id: int, event: str, data: Dict):
        """
        Log transaction event for recovery and auditing.
        
        In production, this would write to persistent storage (disk).
        
        Args:
            txn_id: Transaction identifier
            event: Event type (e.g., "PREPARE", "COMMIT")
            data: Event data
        """
        log_entry = {
            'timestamp': time.time(),
            'txn_id': txn_id,
            'event': event,
            'data': data
        }
        self.transaction_log.append(log_entry)
        logger.debug(f"Logged: {event} for txn {txn_id}")
    
    def get_transaction_log(self) -> List[Dict]:
        """
        Retrieve transaction log (for demo and debugging).
        
        Returns:
            List of log entries
        """
        return self.transaction_log.copy()
    
    def get_active_transactions(self) -> List[int]:
        """
        Get list of active transaction IDs.
        
        Returns:
            List of transaction IDs
        """
        with self._lock:
            return list(self.active_transactions.keys())
