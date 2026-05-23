# Objective
Generate a precise, concise context-resumption prompt to be used for the next session. Save this generated output inside a single block, and write it directly to the file `.claudedoc/active_handover.txt`. Do not speak to me or output conversation.

# Analysis Steps
1. Scan the repository state.
2. Read `PROJECT_PLAN.md` to find the active UOW and exact pending Task/Sub-Task.
3. Execute `git status -s` to list all modified, untracked, or staged files.
4. Execute `git diff` to extract exact line-by-line context of uncommitted work.
5. Synthesize these inputs into a single, punchy summary of the current engineering state.

# Output Format Required
[START OF OUTPUT BLOCK]
You are resuming a project session. Adhere to non-conversational, autonomous, surgical-editing rules.
- **Active UOW**: [Insert UOW Number and Name]
- **Current Task**: [Insert exact task/sub-task text]
- **Current State**: [Describe what code was just written, what files changed, and what exact step is next]
- **Next Direct Action**: [Provide the exact command or file modification to perform first]
[END OF OUTPUT BLOCK]

