#!/usr/bin/env python3
"""
Quick Start Script for Distributed Concurrency Control Project

This script provides an interactive menu for:
- Running tests
- Running demos
- Viewing documentation

Author: Michael Gatundu (P15/1909/2022)
Course: ICS319 - Distributed Systems
"""

import sys
import os
import subprocess

def print_banner():
    """Print project banner."""
    print("""
╔══════════════════════════════════════════════════════════════════╗
║                                                                  ║
║   DISTRIBUTED CONCURRENCY CONTROL - P15/1909/2022               ║
║                                                                  ║
║   Student: Michael Gatundu                                      ║
║   Course:  ICS319 - Distributed Systems                         ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════════╝
""")

def print_menu():
    """Print main menu."""
    print("\nMain Menu:")
    print("  1. Run Complete Test Suite")
    print("  2. Run Interactive Demo (for Professor)")
    print("  3. Run Individual Test")
    print("  4. View Project Structure")
    print("  5. View README")
    print("  6. Exit")
    print()

def run_tests():
    """Run complete test suite."""
    print("\n" + "="*70)
    print("Running Complete Test Suite...")
    print("="*70 + "\n")
    
    result = subprocess.run(
        [sys.executable, "tests/test_all.py"],
        cwd=os.path.dirname(os.path.abspath(__file__))
    )
    
    return result.returncode == 0

def run_demo():
    """Run interactive demo."""
    print("\n" + "="*70)
    print("Launching Interactive Demo System...")
    print("="*70 + "\n")
    
    print("NOTE: This demo is designed for live presentation.")
    print("      It will pause between sections for observation.")
    print()
    input("Press Enter to continue...")
    
    subprocess.run(
        [sys.executable, "demo/demo_scenarios.py"],
        cwd=os.path.dirname(os.path.abspath(__file__))
    )

def run_individual_test():
    """Run individual test class."""
    print("\nAvailable Test Classes:")
    print("  1. TestLockManager")
    print("  2. TestRaceConditions")
    print("  3. TestDeadlockDetection")
    print("  4. TestTwoPhaseCommit")
    print()
    
    choice = input("Enter test number (1-4): ").strip()
    
    test_map = {
        '1': 'TestLockManager',
        '2': 'TestRaceConditions',
        '3': 'TestDeadlockDetection',
        '4': 'TestTwoPhaseCommit'
    }
    
    if choice in test_map:
        test_class = test_map[choice]
        print(f"\nRunning {test_class}...")
        
        subprocess.run(
            [sys.executable, "-m", "unittest", f"tests.test_all.{test_class}"],
            cwd=os.path.dirname(os.path.abspath(__file__))
        )
    else:
        print("Invalid choice.")

def view_structure():
    """Display project structure."""
    print("\n" + "="*70)
    print("Project Structure")
    print("="*70 + "\n")
    
    structure = """
distributed-concurrency-control/
│
├── src/                          # Core implementation
│   ├── transaction.py            # Transaction state management
│   ├── lock_manager.py           # Task 1: S2PL lock manager
│   ├── deadlock_detector.py      # Task 3: Deadlock detection
│   ├── coordinator.py            # Two-Phase Commit coordinator
│   └── database_node.py          # Database node implementation
│
├── tests/
│   └── test_all.py              # Comprehensive test suite (11 tests)
│
├── demo/
│   └── demo_scenarios.py        # Interactive demo (4 scenarios)
│
├── requirements.txt             # Dependencies (stdlib only)
├── README.md                    # Complete documentation
└── run.py                       # This script

Key Features Implemented:
  ✓ Task #1: Lock Manager with S2PL
  ✓ Task #2: Deadlock Prevention (Wait-Die)
  ✓ Task #3: Deadlock Detection (DFS cycle detection)
  ✓ Two-Phase Commit Protocol
  ✓ Race Condition Prevention
  ✓ Comprehensive Testing
  ✓ Interactive Demonstrations
"""
    
    print(structure)

def view_readme():
    """Display README content."""
    readme_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "README.md"
    )
    
    if os.path.exists(readme_path):
        with open(readme_path, 'r') as f:
            content = f.read()
        
        # Display first part
        lines = content.split('\n')
        for i, line in enumerate(lines[:50]):
            print(line)
        
        if len(lines) > 50:
            print("\n[... README continues ...]")
            print("\nView full README: cat README.md")
    else:
        print("README.md not found.")

def main():
    """Main entry point."""
    try:
        while True:
            print_banner()
            print_menu()
            
            choice = input("Enter your choice (1-6): ").strip()
            
            if choice == '1':
                run_tests()
                input("\nPress Enter to return to menu...")
                
            elif choice == '2':
                run_demo()
                input("\nPress Enter to return to menu...")
                
            elif choice == '3':
                run_individual_test()
                input("\nPress Enter to return to menu...")
                
            elif choice == '4':
                view_structure()
                input("\nPress Enter to return to menu...")
                
            elif choice == '5':
                view_readme()
                input("\nPress Enter to return to menu...")
                
            elif choice == '6':
                print("\nThank you for using the Distributed Concurrency Control System!")
                print("Project: P15/1909/2022 - Michael Gatundu\n")
                sys.exit(0)
                
            else:
                print("\nInvalid choice. Please enter 1-6.")
                input("Press Enter to continue...")
    
    except KeyboardInterrupt:
        print("\n\nExiting...")
        sys.exit(0)
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    # Check Python version
    if sys.version_info < (3, 8):
        print("Error: Python 3.8 or higher required.")
        print(f"Current version: {sys.version}")
        sys.exit(1)
    
    main()
