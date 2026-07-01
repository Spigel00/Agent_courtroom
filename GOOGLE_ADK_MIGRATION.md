# Google Agent Development Kit Migration

## Overview

This project has been migrated to use **Google's Agent Development Kit (ADK)** with **local LLM support**. All three agents (Prosecutor, Defense, and Judge) are now implemented as proper agents with structured roles, capabilities, and autonomous decision-making.

## Key Changes

### 1. Local LLM Support (No Hardcoding!)

The system now supports **multiple local LLM backends** - no API keys required:

- **Ollama** - Easy local LLM server (recommended)
- **LM Studio** - OpenAI-compatible local server
- **Any OpenAI-compatible endpoint** - Generic support

### 2. Google ADK Agent Framework

Each agent is now a proper **Google ADK agent** with:

- **Defined Role**: Prosecutor, Defense Attorney, or Judge
- **Capabilities**: Specific skills each agent can perform
- **Autonomous Operation**: Independent decision-making
- **State Management**: Kafka offsets + in-memory state
- **Tool Integration**: LLM reasoning + fallback logic

### 3. Configuration Updates

New configuration file with flexible LLM backend selection:

```python
# Choose your backend
LLM_BACKEND = 'ollama'  # or 'lmstudio' or 'openai-compatible'

# Ollama settings
OLLAMA_BASE_URL = 'http://localhost:11434'
OLLAMA_MODEL = 'llama2'  # or 'mistral', 'codellama', 'gemma', etc.

# LM Studio settings
LMSTUDIO_BASE_URL = 'http://localhost:1234/v1'
LMSTUDIO_MODEL = 'local-model'

# Generic OpenAI-compatible endpoint
OPENAI_COMPATIBLE_BASE_URL = 'http://localhost:8000/v1'
OPENAI_COMPATIBLE_MODEL = 'local-model'
```

## Architecture

### Agent Roles

#### 1. Prosecutor Agent
- **Role**: `prosecutor`
- **Capabilities**: 
  - `case_analysis`
  - `severity_assessment`
  - `legal_argumentation`
- **Input**: Cases from `cases` topic
- **Output**: Prosecution arguments to `prosecution_arguments` topic
- **LLM Usage**: Builds strong, nuanced prosecution arguments

#### 2. Defense Agent
- **Role**: `defense_attorney`
- **Capabilities**:
  - `mitigation_analysis`
  - `circumstance_assessment`
  - `legal_defense`
- **Input**: Cases from `cases` topic (same as prosecutor!)
- **Output**: Defense arguments to `defense_arguments` topic
- **LLM Usage**: Finds mitigating circumstances, builds defense

#### 3. Judge Agent
- **Role**: `impartial_judge`
- **Capabilities**:
  - `evidence_correlation`
  - `legal_reasoning`
  - `fair_verdict_rendering`
  - `multi_stream_processing`
- **Input**: Both `prosecution_arguments` and `defense_arguments` topics
- **Output**: Verdicts to `verdicts` topic
- **LLM Usage**: Balanced reasoning, fair verdict rendering

## Installation

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

This installs:
- `google-generativeai` - Google ADK
- `openai` - OpenAI-compatible client for local LLMs
- `kafka-python` - Kafka client
- `requests` - HTTP client for Ollama

### 2. Setup Local LLM (Choose One)

#### Option A: Ollama (Recommended)

```bash
# Install Ollama
curl -fsSL https://ollama.com/install.sh | sh

# Pull a model
ollama pull llama2
# or: ollama pull mistral
# or: ollama pull codellama
# or: ollama pull gemma

# Start Ollama (usually auto-starts)
ollama serve
```

#### Option B: LM Studio

1. Download from [lmstudio.ai](https://lmstudio.ai)
2. Load any model
3. Start the local server (default: localhost:1234)
4. Update `config.py`: `LLM_BACKEND = 'lmstudio'`

#### Option C: Other OpenAI-Compatible Server

Any local LLM server with OpenAI-compatible API:
- LocalAI
- text-generation-webui with API extension
- vLLM
- etc.

Update `config.py` with your endpoint details.

### 3. Configure Backend

Edit `config.py`:

```python
# Choose your backend
LLM_BACKEND = 'ollama'  # or 'lmstudio' or 'openai-compatible'

# Update model name if needed
OLLAMA_MODEL = 'llama2'  # or your preferred model
```

## Usage

### Start Kafka

```bash
# Terminal 1: Start Zookeeper
./scripts/start_zookeeper.sh

# Terminal 2: Start Kafka
./scripts/start_kafka.sh
```

### Run Agents

Each agent runs independently:

```bash
# Terminal 3: Prosecutor Agent
python agents/prosecutor.py

# Terminal 4: Defense Agent
python agents/defense.py

# Terminal 5: Judge Agent
python agents/judge.py
```

### Generate Cases

```bash
# Terminal 6: Create a quick case
python producers/quick_case.py

# Or: Interactive producer
python producers/interactive_producer.py
```

## Agent Operation Modes

Each agent operates in one of two modes:

### 🤖 LLM Mode
- Uses local LLM for sophisticated reasoning
- Nuanced, context-aware arguments
- More natural language
- Requires local LLM server running

### 📐 Rule-Based Mode
- Fallback when LLM unavailable
- Keyword-based analysis
- Reliable and fast
- No external dependencies

Agents **automatically fall back** to rule-based mode if:
- LLM server not running
- Model not loaded
- Request timeout
- Any LLM error

## Benefits

### 1. No API Keys Required
- 100% local LLMs
- No external API dependencies
- Complete privacy
- No usage costs

### 2. Agent Framework
- Structured agent architecture
- Clear roles and capabilities
- Autonomous operation
- State management built-in

### 3. Flexibility
- Multiple LLM backend support
- Easy to switch models
- Graceful fallback
- Configuration-driven

### 4. Kafka Integration
- Independent agent operation
- Automatic offset tracking
- Multi-consumer patterns
- Event-driven architecture

## Troubleshooting

### LLM Not Available

If you see: `⚠️  LLM Not Available - Using rule-based fallback`

**Ollama:**
```bash
# Check if running
ollama list

# If not, start it
ollama serve

# Verify model is pulled
ollama pull llama2
```

**LM Studio:**
- Ensure server is started in LM Studio
- Check URL is `http://localhost:1234/v1`
- Verify model is loaded

### Agents Using Rule-Based Mode

Check agent output:
- `🤖 LLM Mode` = Using local LLM ✅
- `📐 Rule-Based Mode` = Fallback ⚠️

To enable LLM mode:
1. Start your LLM server (Ollama/LM Studio)
2. Verify model is loaded
3. Restart agents
4. Look for: `✅ LLM Available: <model> via <backend>`

### Testing LLM Connection

```bash
# Test LLM client
python test_llm.py
```

## Performance

### LLM Mode
- Response time: 2-10 seconds (depends on model/hardware)
- Quality: High (nuanced reasoning)
- Resource usage: Medium-High (GPU recommended)

### Rule-Based Mode
- Response time: < 100ms
- Quality: Basic (keyword matching)
- Resource usage: Minimal

## Future Enhancements

Potential improvements:
- Agent memory and learning
- Multi-agent collaboration tools
- Advanced LLM prompting strategies
- Agent performance metrics
- Chain-of-thought reasoning
- Tool use for research

## Migration Notes

### What Changed

**Before:**
- Hardcoded Ollama endpoint
- Simple LLM wrapper
- Basic agent structure

**After:**
- Flexible LLM backend configuration
- Google ADK agent framework
- Structured agent roles and capabilities
- Enhanced state management
- Better error handling
- Comprehensive fallback logic

### Backward Compatibility

The system maintains backward compatibility:
- All existing Kafka topics work unchanged
- Message formats identical
- Can run in pure rule-based mode (set `ENABLE_LLM = False`)

## Summary

This migration transforms the system from simple message processors into **true autonomous agents** powered by Google's Agent Development Kit and local LLMs. Each agent has a defined role, specific capabilities, and can reason about cases using sophisticated AI models - all running locally without any API keys or external dependencies!

**Key Achievement**: Fully functional AI agent system running 100% locally with graceful degradation. 🎉
