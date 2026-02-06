"""
Distributed Deadlock Detection - Task #3

Implements background deadlock detection using Wait-For Graphs and DFS cycle detection.

Key Features:
- Deterministic DFS cycle detection (explores lowest txn_id first)
- Aborts youngest transaction in cycle (minimizes lost work)
- Runs periodically in background thread
- Handles distributed deadlocks across multiple nodes

Deadlock occurs when:
- T1 waits for T2
- T2 waits for T3
- T3 waits for T1 (cycle!)

Research shows ~90% of deadlocks involve exactly 2 transactions,
so we prioritize detecting length-2 cycles.

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import threading
import time
import logging
from typing import Dict, Set, List, Optional, Tuple
from collections import defaultdict, deque
from transaction import TransactionState

logger = logging.getLogger(__name__)


class DeadlockDetector:
    """
    Background deadlock detector using Wait-For Graph analysis.
    
    Algorithm:
    1. Periodically collect Wait-For Graph from all lock managers
    2. Build global WFG (Wait-For Graph)
    3. Run deterministic DFS to find cycles
    4. Abort youngest transaction in each cycle
    
    Determinism ensures reproducible results across runs (important for testing).
    """
    
    # Configuration constants
    CYCLE_DETECTION_INTERVAL = 2.0  # Seconds between detection runs
    MAX_DETECTION_DEPTH = 100       # Prevent infinite loops in corrupted graphs
    
    def __init__(self, lock_managers: List['LockManager']):
        """
        Initialize deadlock detector.
        
        Args:
            lock_managers: List of LockManager instances to monitor
        """
        self.lock_managers = lock_managers
        self.running = False
        self.detection_thread: Optional[threading.Thread] = None
        
        # Statistics
        self.deadlocks_detected = 0
        self.transactions_aborted = 0
        
        logger.info(f"DeadlockDetector initialized monitoring {len(lock_managers)} lock managers")
    
    def start(self):
        """Start background deadlock detection thread."""
        if self.running:
            logger.warning("DeadlockDetector already running")
            return
        
        self.running = True
        self.detection_thread = threading.Thread(
            target=self._detection_loop,
            name="DeadlockDetector",
            daemon=True
        )
        self.detection_thread.start()
        logger.info("DeadlockDetector started")
    
    def stop(self):
        """Stop background deadlock detection thread."""
        if not self.running:
            return
        
        self.running = False
        if self.detection_thread:
            self.detection_thread.join(timeout=5.0)
        logger.info("DeadlockDetector stopped")
    
    def _detection_loop(self):
        """
        Main detection loop - runs periodically in background.
        
        This is the core of Task #3: continuous monitoring for deadlocks.
        """
        while self.running:
            try:
                # Step 1: Build global Wait-For Graph
                global_wfg = self._build_global_wfg()
                
                if not global_wfg:
                    # No waiting transactions, skip detection
                    time.sleep(self.CYCLE_DETECTION_INTERVAL)
                    continue
                
                # Step 2: Detect cycles using deterministic DFS
                cycles = self._detect_cycles(global_wfg)
                
                # Step 3: Resolve deadlocks by aborting youngest in each cycle
                if cycles:
                    self._resolve_deadlocks(cycles)
                
                # Wait before next detection cycle
                time.sleep(self.CYCLE_DETECTION_INTERVAL)
                
            except Exception as e:
                logger.error(f"Error in deadlock detection loop: {e}", exc_info=True)
                time.sleep(self.CYCLE_DETECTION_INTERVAL)
    
    def _build_global_wfg(self) -> Dict[int, Set[int]]:
        """
        Collect and merge Wait-For Graphs from all lock managers.
        
        Creates a global view of resource dependencies across all nodes.
        Format: {waiting_txn: set_of_blocking_txns}
        
        Returns:
            Global Wait-For Graph
        """
        global_wfg = defaultdict(set)
        
        for lock_manager in self.lock_managers:
            local_wfg = lock_manager.get_wait_for_graph()
            
            for waiting_txn, blocking_txns in local_wfg.items():
                global_wfg[waiting_txn].update(blocking_txns)
        
        return dict(global_wfg)
    
    def _detect_cycles(self, wfg: Dict[int, Set[int]]) -> List[List[int]]:
        """
        Detect all cycles in Wait-For Graph using deterministic DFS.
        
        CRITICAL: Explores nodes in sorted order (lowest txn_id first) to ensure
        deterministic results. This is a project requirement.
        
        Algorithm:
        1. For each unvisited node (in sorted order)
        2. Start DFS traversal
        3. If we revisit a node in current path -> cycle found
        4. Extract the cycle from the path
        
        Args:
            wfg: Wait-For Graph {waiting_txn: {blocking_txns}}
            
        Returns:
            List of cycles, where each cycle is a list of txn_ids
        """
        cycles = []
        visited = set()
        rec_stack = []  # Current DFS path (for cycle detection)
        
        # Get all nodes (both waiting and blocking transactions)
        all_nodes = set(wfg.keys())
        for blocking_set in wfg.values():
            all_nodes.update(blocking_set)
        
        # CRITICAL: Sort nodes to ensure deterministic exploration order
        sorted_nodes = sorted(all_nodes)
        
        def dfs(node: int, path: List[int]) -> Optional[List[int]]:
            """
            Depth-First Search to find cycles.
            
            Args:
                node: Current transaction being explored
                path: Path taken to reach this node
                
            Returns:
                Cycle if found, None otherwise
            """
            if len(path) > self.MAX_DETECTION_DEPTH:
                logger.warning(f"DFS exceeded max depth at txn {node}")
                return None
            
            if node in rec_stack:
                # Cycle detected! Extract the cycle from path
                cycle_start = rec_stack.index(node)
                cycle = rec_stack[cycle_start:] + [node]
                return cycle
            
            if node in visited:
                return None
            
            visited.add(node)
            rec_stack.append(node)
            
            # Explore neighbors in sorted order (deterministic)
            neighbors = sorted(wfg.get(node, []))
            for neighbor in neighbors:
                cycle = dfs(neighbor, path + [neighbor])
                if cycle:
                    return cycle
            
            rec_stack.pop()
            return None
        
        # Run DFS from each unvisited node
        for start_node in sorted_nodes:
            if start_node not in visited:
                cycle = dfs(start_node, [start_node])
                if cycle:
                    # Remove duplicate at end (cycle notation includes start node twice)
                    if len(cycle) > 1 and cycle[0] == cycle[-1]:
                        cycle = cycle[:-1]
                    cycles.append(cycle)
        
        return cycles
    
    def _resolve_deadlocks(self, cycles: List[List[int]]):
        """
        Resolve deadlocks by aborting youngest transaction in each cycle.
        
        Youngest = highest timestamp (created most recently).
        This minimizes the amount of work lost.
        
        Args:
            cycles: List of detected cycles
        """
        logger.warning(f"DEADLOCK DETECTED: {len(cycles)} cycle(s) found")
        
        for cycle_num, cycle in enumerate(cycles):
            logger.warning(f"Cycle {cycle_num + 1}: {' -> '.join(map(str, cycle))} -> {cycle[0]}")
            
            # Find youngest transaction in cycle (highest timestamp)
            youngest_txn = None
            youngest_timestamp = None
            
            for lock_manager in self.lock_managers:
                for txn_id in cycle:
                    txn = lock_manager.transactions.get(txn_id)
                    if txn:
                        if youngest_timestamp is None or txn.timestamp > youngest_timestamp:
                            youngest_timestamp = txn.timestamp
                            youngest_txn = txn
            
            if youngest_txn:
                logger.warning(f"Aborting youngest transaction in cycle: {youngest_txn.txn_id}")
                
                # Abort the transaction
                youngest_txn.transition_state(TransactionState.ABORTING)
                
                # Signal any pending lock requests so the waiting thread unblocks
                for lock_manager in self.lock_managers:
                    for lock_table in lock_manager.lock_tables.values():
                        with lock_table._lock:
                            for request in lock_table.wait_queue:
                                if request.transaction.txn_id == youngest_txn.txn_id:
                                    request.aborted = True
                                    request.event.set()  # Wake up waiting thread
                
                # Release all locks held by this transaction
                for lock_manager in self.lock_managers:
                    if youngest_txn.txn_id in lock_manager.transactions:
                        lock_manager.unlock_all(youngest_txn)
                
                self.deadlocks_detected += 1
                self.transactions_aborted += 1
                
                logger.info(f"Deadlock resolved. Transaction {youngest_txn.txn_id} aborted.")
            else:
                logger.error(f"Could not find transaction objects for cycle: {cycle}")
    
    def _find_length_two_cycles(self, wfg: Dict[int, Set[int]]) -> List[Tuple[int, int]]:
        """
        Optimized detection of length-2 cycles (T1 -> T2 -> T1).
        
        Research shows ~90% of deadlocks are length-2, so we can optimize
        by checking these first.
        
        Args:
            wfg: Wait-For Graph
            
        Returns:
            List of (txn_a, txn_b) pairs forming 2-cycles
        """
        length_two_cycles = []
        
        for txn_a, blocking_set in wfg.items():
            for txn_b in blocking_set:
                # Check if txn_b also waits for txn_a
                if txn_a in wfg.get(txn_b, set()):
                    # Avoid duplicates: only add if txn_a < txn_b
                    if txn_a < txn_b:
                        length_two_cycles.append((txn_a, txn_b))
        
        return length_two_cycles
    
    def get_statistics(self) -> Dict[str, int]:
        """
        Get detection statistics for monitoring and demo.
        
        Returns:
            Dictionary with statistics
        """
        return {
            'deadlocks_detected': self.deadlocks_detected,
            'transactions_aborted': self.transactions_aborted,
            'lock_managers_monitored': len(self.lock_managers)
        }
    
    def force_detection(self) -> List[List[int]]:
        """
        Manually trigger deadlock detection (useful for testing/demo).
        
        Returns:
            List of detected cycles
        """
        global_wfg = self._build_global_wfg()
        cycles = self._detect_cycles(global_wfg)
        
        if cycles:
            self._resolve_deadlocks(cycles)
        
        return cycles


class WaitForGraphVisualizer:
    """
    Helper class to visualize Wait-For Graphs for demos and debugging.
    
    Generates ASCII art representation of the graph.
    """
    
    @staticmethod
    def visualize(wfg: Dict[int, Set[int]]) -> str:
        """
        Create ASCII visualization of Wait-For Graph.
        
        Args:
            wfg: Wait-For Graph
            
        Returns:
            String representation
        """
        if not wfg:
            return "Wait-For Graph: (empty)"
        
        lines = ["Wait-For Graph:"]
        lines.append("=" * 50)
        
        # Sort for consistent output
        for waiting_txn in sorted(wfg.keys()):
            blocking_txns = sorted(wfg[waiting_txn])
            if blocking_txns:
                blocking_str = ", ".join(f"T{b}" for b in blocking_txns)
                lines.append(f"  T{waiting_txn} --> [{blocking_str}]")
        
        lines.append("=" * 50)
        return "\n".join(lines)
    
    @staticmethod
    def detect_and_visualize(wfg: Dict[int, Set[int]]) -> str:
        """
        Visualize graph and highlight any cycles.
        
        Args:
            wfg: Wait-For Graph
            
        Returns:
            String with graph and cycle information
        """
        output = [WaitForGraphVisualizer.visualize(wfg)]
        
        # Simple cycle detection for visualization
        detector = DeadlockDetector([])  # Dummy instance for cycle detection
        cycles = detector._detect_cycles(wfg)
        
        if cycles:
            output.append("\n⚠️  DEADLOCK DETECTED!")
            for i, cycle in enumerate(cycles):
                cycle_str = " -> ".join(f"T{t}" for t in cycle)
                output.append(f"  Cycle {i+1}: {cycle_str} -> T{cycle[0]}")
        else:
            output.append("\n✓ No deadlocks detected")
        
        return "\n".join(output)
