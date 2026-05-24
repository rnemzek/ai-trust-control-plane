# Project Plan: Agentic AI Trust Control Plane (Microservices)

## [X] UOW 01: Multi-Service Skeleton & Ingress Gateway
This unit establishes the physical multi-container workspace folder structure, defines the abstracted messaging interfaces, and launches the Core Gateway routing plane.


- [X] **Task 1.1: Multi-Service Layout and Dockerfiles**
  - [X] Initialize structural module directories: `services/gateway/`, `services/policy/`, `services/integrations/`, and `shared/`.
  - [X] Create standardized multi-stage Dockerfiles for Python microservices.
  
- [X] **Task 1.2: Abstracted Inter-Service Broker Interface**
  - [X] Create `shared/comms.py` implementing the abstracted `BaseEventBroker` interface facade.
  - [X] Implement the Redis Streams underlying driver under `shared/redis_broker.py` to seamlessly encapsulate publishing and consumer subscription logic.

- [X] **Task 1.3: Gateway Persona Routing Architecture**
  - [X] Implement `services/gateway/main.py` using FastAPI running on port 8100.
  - [X] Mount explicit API sub-routers for `/v1/agent`, `/v1/client`, and `/v1/admin`.
  - [X] Build the core ingest pipeline on the agent path to parse payloads, stamp a unique `Trace-ID`, drop an event into the broker interface, and emit structured logs to stdout.

- [X] **Task 1.4: Container Health Matrix Verification**
  - [X] Add unified JSON logging formats across all execution scopes.
  - [X] Wire `/healthz` endpoints into the gateway to report overall connection health to underlying dependencies.

- [X] **Task 1.5: UOW 01 COMPLETE**
  - [X] Execute `docker compose up --build` and ensure all containers sync up on the shared network.
  - [X] Surgically check off this block to advance execution state.


## [X] UOW 02: Agnostic Tool Framework & Decoupled Policy Worker
This unit of work builds the abstract integration layer, hooks up the initial Composio adapter, and implements the decoupled background Policy Service container to process ALLOW/DENY/HITL evaluations.

- [X] **Task 2.1: Abstract Tool Integration Interface**
  - [X] Create `shared/tools_base.py` defining the abstract `BaseToolProvider` class.
  - [X] Implement standardized Pydantic v2 schemas for `ToolDefinition`, `ExecutionRequest`, and `ExecutionResult` to ensure provider-agnostic data shapes.

- [X] **Task 2.2: Composio Provider Adapter Implementation**
  - [X] Create `services/integrations/composio_adapter.py` subclassing `BaseToolProvider`.
  - [X] Implement mapping logic to safely translate Composio tool catalogs and execution signatures into the shared abstract schemas.

- [X] **Task 2.3: Decoupled Policy Service Worker**
  - [X] Build the core execution engine loop inside `services/policy/main.py`.
  - [X] Configure the worker to use `shared/comms.py` to listen for inbound agent request events from the stream bus.
  - [X] Implement rule evaluation logic that stamps a status result: `ALLOW`, `DENY`, or `REQUIRE_APPROVAL` (HITL).

- [X] **Task 2.4: Asynchronous Processing & State Response**
  - [X] Ensure the Policy Worker publishes the evaluation verdict event back onto the broker bus when complete.
  - [X] Implement structured JSON telemetry output tracking policy latency (how fast the rule evaluated) and token footprints.

- [X] **Task 2.5: UOW 02 COMPLETE**
  - [X] Validate the event loop by pushing a mock agent request to the Gateway and verifying the Policy Worker processes it off the stream.
  - [X] Mark UOW 02 as fully processed inside this manifest file.


## [X] UOW 03: Multi-Persona API Ingress & Async Response Egress
This unit of work builds the client/agent registration endpoints, the high-throughput asynchronous agent traffic paths, the webhook callback engine, and the 90-day partitioned audit ledger.

- [X] **Task 3.1: Client Onboarding & Agent Registration Routes**
  - [X] Implement `services/gateway/routers/client.py` endpoints for self-service tenant onboarding.
  - [X] Implement `services/gateway/routers/agent.py` registration endpoints to generate secure agent access tokens and store capabilities mappings.

- [X] **Task 3.2: Async Agent Ingress Endpoint**
  - [X] Build the core agent traffic route (`POST /v1/agent/request`).
  - [X] Ensure it performs fast Pydantic schema verification, stamps an immutable `Trace-ID`, drops a `request.received` event onto the broker stream, and immediately fires back an HTTP `202 Accepted` tracking token response.

- [X] **Task 3.3: Decoupled Egress Loops (Polling & Webhooks)**
  - [X] Implement a lightweight status polling route (`GET /v1/agent/request/{trace_id}`) allowing synchronous clients to query execution results.
  - [X] Build an out-of-band webhook dispatch worker within `services/gateway/` that watches the broker stream for finished tool results and pushes them directly back to target agent callback URLs.

- [X] **Task 3.4: Partitioned Audit Ledger & 90-Day Retention**
  - [X] Create a centralized logging repository module in `shared/database.py` that hooks into your containerized Postgres database.
  - [X] Write a structured audit event logger that records every lifecycle transition (`RECEIVED` ➡️ `POLICY_CHECKING` ➡️ `COMPLETED`) as an immutable row.
  - [X] Implement a clean, database-native background function or script skeleton that applies temporal boundaries to automatically purge audit entries older than 90 days.

- [X] **Task 3.5: UOW 03 COMPLETE**
  - [X] Test the full async circle: POST an agent request, intercept the 202, watch the workers process it via logs, and fetch the final payload via the polling endpoint.
  - [X] Mark UOW 03 as fully processed inside this manifest file.


## [X] UOW 04: Standalone Frontend & Admin "Eye Candy"
This unit builds your standalone React/Vite web user interface, hooks up the Human-in-the-Loop (HITL) approval queues, and builds the secure, browser-based terminal connection.

- [X] **Task 4.1: Standalone React/Vite Boilerplate Container**
  - [X] Initialize a separate containerized frontend application under frontend/ using Vite, React, TypeScript, and Tailwind CSS.
  - [X] Expose it on an isolated port (e.g., 8180) and configure proxy routing to your Gateway API.

- [X] **Task 4.2: Human-in-the-Loop (HITL) Interactive Queue**
  - [X] Build an admin dashboard view displaying agent actions paused at the AWAITING_APPROVAL lifecycle stage.
  - [X] Display side-by-side JSON structural diffs of what the AI agent is attempting to do (e.g., arguments passed to a tool).
  - [X] Implement immediate REST actions (POST /v1/admin/approvals/{id}/decide) to publish an unblocking ALLOW or DENY event back onto the stream bus.

- [X] **Task 4.3: "Eye Candy" Web-Browser Terminal Interface**
  - [X] Mount a highly secure WebSocket router under the gateway admin domain: WS /v1/admin/shell.
  - [X] Write a backend utility that spawns a constrained Python pseudo-terminal sub-process (pty) targeting a designated worker shell.
  - [X] Embed Xterm.js into your frontend React application to handle input/output rendering, allowing admins to spin up a terminal session natively within their web browser.

- [X] **Task 4.4: AI-Native Performance & Token Usage Reporting**
  - [X] Create clean, responsive dashboard charts using a lightweight library like Recharts.
  - [X] Visualize metrics that map to AI operations: Token consumption velocities, cumulative execution costs, system latency overhead, and Policy distribution splits (ALLOW vs. DENY vs. HITL).

- [X] **Task 4.5: UOW 04 COMPLETE**
  - [X] Run an end-to-end user evaluation pass: verify client onboarding, let an agent request trigger a HITL block, approve it via the UI, and verify the browser-terminal session opens cleanly.


## [X] UOW 05: Complex Workflow Orchestration & Global Compose
This unit fulfills your stretch goal by introducing a lightweight DAG (Directed Acyclic Graph) workflow engine for multi-step agent actions and optimizes the whole stack for production.

- [X] **Task 5.1: Linear & Parallel Workflow State Machine**
  - [X] Create services/workflow/ or a shared engine that parses complex multi-step transaction blueprints (e.g., Step 1: Write Gdrive file ➡️ Step 2: Send Gchat notification).
  - [X] Support both linear pipelines (Step 1 succeeds ➡️ trigger Step 2) and parallel branches (execute all steps simultaneously and aggregate the results).

- [X] **Task 5.2: Multi-Step Evaluation Guardrails**
  - [X] Ensure the workflow runner routes each individual step back through your agnostic Policy engine independently before execution, allowing step-level DENY or HITL overrides.

- [X] **Task 5.3: The Dead-Letter Queue (DLQ) Reaper Worker**
  - [X] Implement a background management routine that tracks stagnant transaction keys on the Redis stream bus.
  - [X] If a request fails repeatedly or hangs in an AWAITING_APPROVAL state past a timeout limit (e.g., 24 hours), automatically mark it EXPIRED, emit an audit event, and transition it to a Dead-Letter Queue for administrator inspection.

- [X] **Task 5.4: Production Readiness & Total Network Packaging**
  - [X] Finalize your master docker-compose.yml to stitch the frontend container, gateway, policy service, and databases into a single network layout.
  - [X] Ensure all standard production practices pass: clear local .env.example templates, clean logging configurations, and strict schema validation boundaries.

- [X] **Task 5.5: UOW 05 COMPLETE (PROJECT COMPLETED)**
  - [X] Trigger the full operational loop across the multi-service network, verify the workflow execution path, and mark the entire project master plan as complete.


## [ ] UOW 06: E2E Live Traffic Simulation & Data Seeding
This unit builds out the real database seed scripts, hooks up live tool integrations, and executes explicit multi-tenant transaction test cases to generate raw telemetry data.

- [ ] **Task 6.1: Multi-Tenant Database Seeding Script**
  - [ ] Create `scripts/seed_demo_data.py` to populate Postgres with 2 distinct clients, 3 registered agents, and initial tool access control policies.
  
- [ ] **Task 6.2: Live Composio & Custom Tool Verification**
  - [ ] Configure live environment keys in your local `.env` for your active tool providers.
  - [ ] Verify that the abstract tool adapter successfully executes a real live external API request and catches the true JSON response payload.

- [ ] **Task 6.3: Automated End-to-End Test Suite Scripts**
  - [ ] Create `scripts/simulate_agent_traffic.py` using Python `httpx` to continuously blast the Gateway with various request vectors over a 10-minute window.
  - [ ] Case A: High-velocity standard tool calls (verifying `ALLOW` paths and measuring token throughput metrics).
  - [ ] Case B: Injection of prohibited payloads (verifying `DENY` paths and security audit event logging).
  - [ ] Case C: High-risk workflow execution blueprints (verifying `HITL` streaming blocks, manual dashboard approvals, and out-of-band Webhook callbacks).

- [ ] **Task 6.4: UOW 06 COMPLETE**
  - [ ] Run the complete live traffic loop, view the results on your React front-end dashboard, and verify that the Postgres `audit_ledger` is packed with realistic log metrics.
