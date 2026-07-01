# 🏛️ Kafka Courtroom with LLM Agents

> An event-driven courtroom system powered by Apache Kafka and Local LLMs

## 📁 Project Structure

```
Kafka/
├── agents/              # Autonomous agent processes
│   ├── prosecutor.py   # Prosecution agent (LLM + fallback)
│   ├── defense.py      # Defense agent (LLM + fallback)
│   └── judge.py        # Judge agent (LLM + fallback)
├── producers/          # Case producers
│   ├── case_producer.py
│   ├── interactive_producer.py
│   └── quick_case.py
├── llm/                # LLM integration layer
│   ├── llm_client.py  # Ollama client with fallback
│   └── prompts.py     # Agent prompts
├── utils/              # Utility scripts
│   ├── view_topic.py
│   ├── offset_tracker.py
│   └── system_overview.py
├── scripts/            # Shell scripts
│   ├── setup.sh
│   ├── start_zookeeper.sh
│   ├── start_kafka.sh
│   └── run_all_agents.sh
├── config.py           # Configuration
├── requirements.txt
└── README.md
```

## 🤖 LLM Integration

### Using Local LLMs (Ollama)

**Install Ollama:**
```bash
curl -fsSL https://ollama.com/install.sh | sh
```

**Pull a model:**
```bash
# Llama 2 (recommended, 4GB)
ollama pull llama2

# Or Mistral (faster, smaller)
ollama pull mistral

# Or Phi-2 (very small, 1.7GB)
ollama pull phi
```

**Configure model in `config.py`:**
```python
OLLAMA_MODEL = 'llama2'  # or 'mistral', 'phi', etc.
ENABLE_LLM = True
```

### Graceful Fallback

The system automatically falls back to rule-based logic if:
- Ollama is not installed
- Model is not available  
- LLM request fails or times out

You'll see:
- 🤖 for LLM mode
- 📐 for rule-based mode

## 🚀 Quick Start

### 1. Start Kafka
```bash
cd scripts
./start_zookeeper.sh  # Terminal 1
./start_kafka.sh      # Terminal 2
```

### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

### 3. Run Agents (with LLM)
```bash
# Terminal 3
python agents/prosecutor.py

# Terminal 4
python agents/defense.py

# Terminal 5
python agents/judge.py
```

### 4. Publish Cases
```bash
# Terminal 6
python producers/case_producer.py
```

## 📊 Monitor System

```bash
# View all topics
python utils/system_overview.py

# View specific topic
python utils/view_topic.py cases
python utils/view_topic.py verdicts

# Check offset tracking
python utils/offset_tracker.py prosecutor-group cases
```

## 🧪 LLM vs Rule-Based Comparison

Try this experiment:

**1. Run with LLM (if available):**
```bash
python producers/quick_case.py
```

**2. Disable LLM in config.py:**
```python
ENABLE_LLM = False
```

**3. Restart agents and compare:**
- LLM: More nuanced, context-aware arguments
- Rule-based: Consistent, fast, keyword-based

Both produce valid verdicts - LLM just adds personality!

## 💡 Key Features

✅ **Local LLM Support** - Runs entirely offline with Ollama  
✅ **Graceful Fallback** - Works without LLMs  
✅ **Prompted Agents** - LLMs instructed via system prompts  
✅ **Educational** - Logs explain LLM vs rule-based mode  
✅ **Event-Driven** - All communication via Kafka  
✅ **Crash Recovery** - Offset tracking preserves progress  
✅ **Stateful Processing** - Judge joins multiple streams  

## 🎯 What Makes This Special

**Not just another Kafka demo!**

This project demonstrates:
- Hybrid AI/rule-based systems
- LLM integration in distributed systems
- Graceful degradation strategies
- Event-driven microservices
- Stateful stream processing
- Consumer group patterns
- Offset management

**Perfect for:**
- Learning Kafka fundamentals
- Understanding LLM integration
- Building event-driven systems
- Interview preparation
- Portfolio projects

## 📚 Learn More

See [PROJECT_COMPLETE.md](PROJECT_COMPLETE.md) for:
- Detailed architecture
- Kafka concepts explained
- Experiments to try
- Real-world use cases
- Interview talking points

---

**Built with ❤️ to demystify Kafka + LLMs**
