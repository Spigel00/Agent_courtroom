# Kafka Courtroom Configuration

# Kafka Configuration
KAFKA_BROKER = 'localhost:9092'

# Topics
TOPIC_CASES = 'cases'
TOPIC_PROSECUTION = 'prosecution_arguments'
TOPIC_DEFENSE = 'defense_arguments'
TOPIC_VERDICTS = 'verdicts'
TOPIC_COURTROOM_EVENTS = 'courtroom_events'  # NEW: For interrupts, escalations, etc.

# Consumer Groups
CONSUMER_GROUP_PROSECUTOR = 'prosecutor-group'
CONSUMER_GROUP_DEFENSE = 'defense-group'
CONSUMER_GROUP_JUDGE = 'judge-group'

# LLM Configuration - Local LLM Support
# Choose your local LLM backend: 'ollama', 'lmstudio', or 'openai-compatible'
LLM_BACKEND = 'ollama'  

# Ollama Configuration
OLLAMA_BASE_URL = 'http://localhost:11434'
OLLAMA_MODEL = 'llama2'  # or 'mistral', 'codellama', 'gemma', etc.

# LM Studio Configuration (OpenAI-compatible API)
LMSTUDIO_BASE_URL = 'http://localhost:1234/v1'
LMSTUDIO_MODEL = 'local-model'  # Any model loaded in LM Studio

# Generic OpenAI-compatible endpoint (works with many local LLM servers)
OPENAI_COMPATIBLE_BASE_URL = 'http://localhost:8000/v1'
OPENAI_COMPATIBLE_MODEL = 'local-model'

# General LLM Settings
LLM_TIMEOUT = 60  # seconds (increased for local models)
ENABLE_LLM = True  # Set to False to force rule-based mode
LLM_MAX_TOKENS = 2000
LLM_TEMPERATURE = 0.7

# ADK Agent Configuration
AGENT_DECISION_INTERVAL = 0.5  # seconds between decision cycles
AGENT_MAX_CONCURRENT_TASKS = 5  # max tasks in queue before selective filtering
AGENT_INTERRUPT_PROBABILITY = 0.3  # base probability of interrupting
AGENT_ESCALATION_THRESHOLD = 0.7  # aggressiveness threshold for escalation
