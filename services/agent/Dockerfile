FROM python:3.12-slim
WORKDIR /app
COPY services/agent/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/agent/auth.py services/agent/database.py services/agent/fixtures.py services/agent/mcp_client.py ./
COPY services/agent/agent_api.py services/agent/mcp_data.py services/agent/mcp_knowledge.py ./
COPY services/agent/mcp_actions.py services/agent/research_agent.py services/agent/thread_store.py ./
COPY data/documents ./data/documents
EXPOSE 8100 8101
