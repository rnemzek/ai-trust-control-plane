import os
from anthropic import Anthropic

# Trick the client into pointing to your local 3-persona gateway instead of Anthropic's servers
client = Anthropic(base_url="http://localhost:8100/v1/agent", api_key=os.getenv("AGENT_ACCESS_TOKEN"))

# The agent makes a natural language request requiring a tool integration
response = client.messages.create(
    model="claude-3-5-sonnet",
    max_tokens=1024,
    messages=[{"role": "user", "content": "Update our primary client status to 'Active' in Salesforce and ping the engineering team."}]
)

print(f"🤖 Agent Response: {response.content[0].text}")

