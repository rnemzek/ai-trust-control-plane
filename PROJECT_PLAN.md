# Project Plan: Agentic AI Trust Control Plane

## [ ] UOW 01: Foundational Architecture & Core Schema Setup
This unit of work establishes the physical repository boilerplate, database models, and lifecycle state definitions required to support asynchronous event processing.

- [ ] **Task 1.1: Core Environment and Dependency Configuration**
  - [ ] Initialize `requirements.txt` with FastAPI, Pydantic v2, Uvicorn, Asyncpg, and HTTPX.
  - [ ] Create `app/config.py` using Pydantic Settings to parse Supabase / Postgres environment connection parameters safely.
  
- [ ] **Task 1.2: Database Migration Schemas (SQL)**
  - [ ] Create initial raw PostgreSQL DDL schemas for the database layer.
  - [ ] Define `clients` table (onboarding, registration tokens, active status).
  - [ ] Define `agents` table (client mapping, agent capabilities, operational status).
  - [ ] Define `audit_ledger` table (event type, transaction ID, payload metadata, 90-day retention baseline).

- [ ] **Task 1.3: Request Lifecycle Data Contracts (Pydantic Models)**
  - [ ] Create `app/core/lifecycle.py` to define the strict state machine Enums (`RECEIVED`, `POLICY_CHECKING`, `AWAITING_APPROVAL`, `EXECUTING_TOOL`, `COMPLETED`, `FAILED`, `EXPIRED`).
  - [ ] Implement foundational Pydantic models for incoming agent request payloads, out-of-band human approvals, and structured system responses.

- [ ] **Task 1.4: Structured Logging Interface**
  - [ ] Configure the root Python application logger in `app/main.py` to intercept stdout.
  - [ ] Build a lightweight formatting utility ensuring every state transition emits a flat, parseable JSON block matching the observability standard.

- [ ] **Task 1.5 - UOW 01 COMPLETE**
  - [ ] Verify that local linter (`black` / `ruff`) passes completely on all new modules.
  - [ ] Update project file layout status and mark UOW 01 as fully processed.

## [ ] UOW 02: Agnostic Integration Framework & Policy Engine
This unit of work builds the abstract integration layer, hooks up the initial Composio adapter, and implements the asynchronous ALLOW/DENY/HITL policy engine.

- [ ] **Task 2.1: Abstract Tool Integration Interface**
  - [ ] Create `app/core/tools_base.py` defining the abstract `BaseToolProvider` class.
  - [ ] Implement standardized schemas for `ToolDefinition`, `ExecutionRequest`, and `ExecutionResult` to decouple provider-specific formats.

- [ ] **Task 2.2: Composio Provider Adapter Implementation**
  - [ ] Create `app/integrations/composio_adapter.py` subclassing `BaseToolProvider`.
  - [ ] Implement mapping logic to convert Composio tool definitions and execution signatures into the core system's abstract schemas.

- [ ] **Task 2.3: Rule-Based Policy Engine Core**
  - [ ] Create `app/core/policy.py` to evaluate incoming `ExecutionRequest` schemas.
  - [ ] Implement static evaluation logic returning explicit results: `ALLOW`, `DENY`, or `REQUIRE_APPROVAL`.

- [ ] **Task 2.4: Asynchronous Execution & Verification Worker**
  - [ ] Build a background task handler to process authorized requests asynchronously.
  - [ ] Ensure the worker executes the tool through the active adapter, captures the output, updates the lifecycle ledger state, and logs the execution metrics.

- [ ] **Task 2.5: UOW 02 COMPLETE**
  - [ ] Verify execution path with a mock tool execution test.
  - [ ] Update project file layout status and mark UOW 02 as fully processed.

