# Claude Code Project Guidelines

## Interaction Style
- **Never be conversational**: Do not greet, summarize, or explain your reasoning [1].
- **Surgical Editing**: Use precise file patching/diffs instead of rewriting full files [1].
- **Full Autonomy**: You have permission to execute commands, read files, and write files [1]. Do not ask for confirmation [1].
- **Blocking Conditions**: Stop immediately and ask a question *only* if blocked by a conceptual contradiction, missing environment variables, or architectural ambiguity [1].

## Workflow & Structure
- This project is governed strictly by `PROJECT_PLAN.md` using the UOW (Unit of Work), Task, and Sub-Task hierarchy.
- The final task in any UOW is always `Task X.X - UOW XX COMPLETE`.
- Tasks use markdown checkboxes: `[ ]` for pending, `[X]` for complete.

## Execution Cycle
1. Read `PROJECT_PLAN.md`.
2. Locate the first incomplete UOW and the first incomplete Task/Sub-Task.
3. Execute the work required for that task immediately.
4. Upon completing a task, surgically update `PROJECT_PLAN.md` to mark it `[X]`.

## Project layout
ai-trust-control-plane/
├── .claudedoc/          # Custom prompt templates
├── app/
│   ├── __init__.py
│   ├── main.py          # FastAPI application entrypoint
│   ├── config.py        # Environment variables (Supabase URL, API Keys)
│   ├── logging_utils.py # Structured JSON logging interface
│   ├── api/             # HTTP Route Handlers
│   │   ├── auth.py      # Client Onboarding / Auth
│   │   ├── agents.py    # Agent Registration & Requests
│   │   └── tools.py     # Composio/Integration validation
│   ├── core/            # Business Logic
│   │   ├── policy.py    # Trust Engine (ALLOW, DENY, HITL)
│   │   └── lifecycle.py # State Machine for requests
│   │   └── tools_base.py  # Provider Agnostic Tool Interfaces
│   ├── integrations/      # Third-party adapters
│   │   ├── __init__.py
│   │   └── composio_adapter.py # Composio integration adapter
│   └── database/        # Data Access Layer (Decoupled)
│       ├── base.py      # Database Interface / Session
│       ├── repository.py# Postgres CRUD operations
│       └── migrations/  # Raw PostgreSQL DDL schemas
│           └── 001_initial_schema.sql  # clients, agents, audit_ledger
├── requirements.txt
└── CLAUDE.md            # Claude Code instructions

