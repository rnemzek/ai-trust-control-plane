"""Workflow orchestration service (UOW 05).

Runs a lightweight DAG workflow engine (linear + parallel) that routes every
step independently through the shared policy engine, plus the dead-letter queue
(DLQ) reaper that expires stagnant transactions.
"""
