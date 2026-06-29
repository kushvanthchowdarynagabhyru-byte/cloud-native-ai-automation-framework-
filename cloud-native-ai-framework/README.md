# Cloud-Native AI Automation Framework

A production-ready Python framework for building, deploying, and orchestrating AI-powered automation pipelines in the cloud. Define workflows in YAML, plug in AI agents, and run them via REST API, scheduled triggers, webhooks, or event streams.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     REST / WebSocket API                │
│          GET /pipelines   POST /trigger   WS /runs      │
└───────────────────────┬─────────────────────────────────┘
                        │
          ┌─────────────▼──────────────┐
          │    Pipeline Orchestrator   │
          │  (dependency resolution,   │
          │   parallel execution,      │
          │   retry, run tracking)     │
          └──────────┬─────────────────┘
                     │
         ┌───────────▼────────────┐
         │      Agent Registry    │
         │  (plugin discovery,    │
         │   type routing)        │
         └──────┬────────┬────────┘
                │        │
     ┌──────────▼──┐ ┌───▼──────────┐
     │  Built-in   │ │  Your custom  │
     │  Agents     │ │  plugin agents│
     │  llm / http │ │  (drop .py   │
     │  transform  │ │   in plugins/)│
     │  condition  │ └──────────────┘
     └─────────────┘
                     │
          ┌──────────▼──────────┐
          │      Event Bus      │
          │  in-memory / Redis  │
          │  / Kafka            │
          └─────────────────────┘
```

### Components

| Component | File | Purpose |
|---|---|---|
| Entry point | `src/main.py` | Bootstrap and startup |
| Config | `src/utils/config.py` | YAML + env var loading |
| Base agent | `src/agents/base.py` | `BaseAgent` ABC, `Task`, `TaskResult` |
| Agent registry | `src/agents/registry.py` | Plugin discovery and routing |
| LLM agent | `src/agents/plugins/llm_agent.py` | Calls any OpenAI-compatible model |
| HTTP agent | `src/agents/plugins/http_agent.py` | Makes HTTP requests |
| Transform agent | `src/agents/plugins/transform_agent.py` | JMESPath data reshaping |
| Condition agent | `src/agents/plugins/condition_agent.py` | Boolean branching |
| Pipeline model | `src/pipelines/pipeline.py` | YAML pipeline definition |
| Orchestrator | `src/pipelines/orchestrator.py` | Parallel step execution engine |
| Event bus | `src/connectors/event_bus.py` | Pub/sub (in-memory / Redis / Kafka) |
| API server | `src/api/server.py` | FastAPI REST + WebSocket |

---

## Quick start

### 1. Install

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure

Edit `config/framework.yaml` or set environment variables:

```bash
export LLM_API_KEY="sk-..."
export EVENT_BUS__BACKEND=in-memory   # or redis / kafka
```

### 3. Run

```bash
python -m src.main
# API available at http://localhost:8080
```

### 4. Docker

```bash
docker compose up
```

---

## Defining a pipeline

Create a YAML file in `config/pipelines/`:

```yaml
id: "my-pipeline"
name: "My automation"
trigger:
  type: manual          # manual | schedule | event | webhook

steps:
  - name: fetch
    agent: http
    inputs:
      url: "https://api.example.com/data"
      method: GET

  - name: summarise
    agent: llm
    run_after: [fetch]
    inputs:
      prompt: "Summarise: {{ fetch.body }}"
      model: "gpt-4o-mini"
      max_tokens: 200

  - name: notify
    agent: http
    run_after: [summarise]
    inputs:
      url: "https://hooks.example.com/notify"
      method: POST
      body:
        text: "{{ summarise.response }}"
```

---

## Writing a custom agent

```python
# src/agents/plugins/my_agent.py
from src.agents.base import BaseAgent, Task
from typing import Any

class MyAgent(BaseAgent):
    agent_type = "my-agent"          # referenced in pipeline YAML
    description = "Does something custom."
    skills = ["custom"]

    async def execute(self, task: Task) -> dict[str, Any]:
        # task.inputs  — from pipeline YAML
        # task.context — outputs from previous steps
        value = task.inputs.get("value", "")
        return {"result": value.upper()}
```

Drop the file in `src/agents/plugins/` — the registry discovers it automatically on startup.

---

## REST API

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness probe |
| `GET` | `/agents` | List registered agents |
| `GET` | `/pipelines` | List all pipelines |
| `POST` | `/pipelines` | Register a pipeline (JSON body) |
| `POST` | `/pipelines/{id}/trigger` | Start a run |
| `GET` | `/pipelines/{id}/runs` | List runs |
| `GET` | `/runs/{run_id}` | Run status and step results |
| `POST` | `/webhooks/{pipeline_id}` | Webhook trigger |
| `WS` | `/ws/runs/{run_id}` | Stream run status (WebSocket) |

### Example

```bash
# Trigger a pipeline
curl -X POST http://localhost:8080/pipelines/my-pipeline/trigger \
     -H "Content-Type: application/json" \
     -d '{"inputs": {"url": "https://example.com/article"}}'

# Poll run status
curl http://localhost:8080/runs/<run_id>
```

---

## Running tests

```bash
pytest tests/ -v
```

---

## Configuration reference

| Section | Key | Default | Description |
|---|---|---|---|
| `event_bus` | `backend` | `in-memory` | `in-memory`, `redis`, or `kafka` |
| `event_bus` | `url` | `redis://localhost:6379` | Broker URL |
| `agents` | `timeout_seconds` | `60` | Per-task timeout |
| `agents` | `max_concurrency` | `10` | Parallel agent slots |
| `pipelines` | `max_parallel_steps` | `4` | Steps run concurrently |
| `pipelines` | `step_timeout_seconds` | `120` | Per-step timeout |
| `api` | `port` | `8080` | HTTP port |
| `api` | `auth_enabled` | `false` | Enable JWT auth |

All keys can be overridden via env vars: `SECTION__KEY=value`
(e.g. `EVENT_BUS__URL=redis://prod:6379`).

---

## License

MIT
