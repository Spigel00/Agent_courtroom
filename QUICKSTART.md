# 🚀 Quick Start: Autonomous Chaotic Courtroom

## ⚡ TL;DR

```bash
# 1. Start Kafka
./scripts/start_zookeeper.sh
./scripts/start_kafka.sh

# 2. Run ADK agents (3 terminals)
python agents/prosecutor_adk.py
python agents/defense_adk.py  
python agents/judge_adk.py

# 3. Feed chaos
python producers/quick_case.py
```

---

## 📋 Prerequisites

```bash
# Install dependencies
pip install -r requirements.txt

# Optional: Setup local LLM (Ollama)
curl -fsSL https://ollama.com/install.sh | sh
ollama pull llama2
```

---

## 🎬 Step-by-Step Chaos

### Step 1: Start Infrastructure

```bash
# Terminal 1: Zookeeper
cd ~/Kafka
./scripts/start_zookeeper.sh
```

```bash
# Terminal 2: Kafka
cd ~/Kafka
./scripts/start_kafka.sh
```

Wait until you see "Kafka Server started".

---

### Step 2: Launch ADK Agents

**Each agent runs independently with its own personality!**

```bash
# Terminal 3: Prosecutor
python agents/prosecutor_adk.py
```

You'll see:
```
⚖️  AUTONOMOUS PROSECUTOR AGENT (Google ADK) INITIALIZING...
✅ Autonomous Agent Ready!
   🤖 Name: Prosecutor-Alpha
   🎭 Personality:
      - aggressiveness: 0.78
      - patience: 0.31
      - thoroughness: 0.64
      - adaptability: 0.52
   🛠️  Tools: ['analyze_case', 'escalate_charge', 'respond_to_defense']
🚀 AUTONOMOUS AGENT ACTIVATED
```

```bash
# Terminal 4: Defense
python agents/defense_adk.py
```

```bash
# Terminal 5: Judge
python agents/judge_adk.py
```

---

### Step 3: Generate Cases

```bash
# Terminal 6: Case generator
python producers/quick_case.py
```

---

### Step 4: Watch the Chaos! 🔥

Switch between terminals to see:

**Prosecutor terminal:**
```
📥 New case received: case_12345
   Defendant: Alice_Chen
   Charge: Unauthorized production deployment
📋 Task added: Prosecute Alice_Chen... (Priority: 8)

🎯 EXECUTING: Prosecute Alice_Chen...
   ✅ Prosecution published:
      Severity: 8/10
      
🔄 Agent DECIDES to prosecute AGAIN (very aggressive)
```

**Defense terminal:**
```
👂 Prosecution detected: case_12345
⚔️  Agent CHOOSES to COUNTER prosecution (severity 8)
📋 Defense task added: Counter prosecution...

🎯 EXECUTING: Counter prosecution...
   ✅ Counter-argument published
```

**Judge terminal:**
```
📋 Prosecution logged for case_12345 (Total: 2)
📋 Defense logged for case_12345 (Total: 1)
🔔 Event: counter_argument from Defense-Omega

🤔 Judge DECIDES for case_12345: delay_for_clarity
   → Case case_12345 DELAYED (needs more clarity)
```

---

## 🧪 Experiments to Try

### Experiment 1: Flood the System

```bash
# Generate 20 cases rapidly
for i in {1..20}; do python producers/quick_case.py; sleep 0.3; done
```

**Watch for:**
- Agents skipping cases (overloaded)
- Judge delaying verdicts
- Personality affecting decisions

---

### Experiment 2: Kill and Restart

```bash
# In prosecutor terminal, hit Ctrl+C
^C
⚠️  Shutting down autonomous agent...
✅ Agent shutdown complete

📊 Final Stats:
{
  "name": "Prosecutor-Alpha",
  "task_queue_size": 3,
  "stats": {
    "tasks_completed": 15,
    "decisions_made": 23,
    "tools_used": 18
  }
}

# Restart
python agents/prosecutor_adk.py
```

**Watch for:**
- NEW random personality
- Kafka resumes from last offset
- System continues organically

---

### Experiment 3: Observe Emergent Behaviors

Generate a few cases and watch for:

✅ **Multiple arguments per case**
```
Prosecution logged for case_001 (Total: 3)
⚠️  Prosecution submitted 3 arguments - considering sanction
```

✅ **Strategic delays**
```
Agent CHOOSES to WAIT for prosecution before defending case_002
```

✅ **Escalations**
```
Agent CHOOSES to INTERRUPT defense for case_003!
   → Escalation task created
🔥 Prosecution ESCALATED case_003!
```

✅ **Sanctions**
```
⚠️  SANCTIONED by judge! Reason: excessive arguments
   Personality adjusted: aggressiveness now 0.65
```

✅ **Late evidence**
```
   → Agent introduces LATE EVIDENCE
   ✅ Late evidence introduced!
```

✅ **Dismissals**
```
⚖️  Agent sees WEAK prosecution - considering dismissal request
   ✅ Dismissal requested for case_004
   → Judge GRANTS dismissal!
```

---

## 📊 Monitoring the Chaos

### View Kafka Topics

```bash
# View prosecution arguments
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic prosecution_arguments --from-beginning

# View courtroom events (NEW!)
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic courtroom_events --from-beginning

# View verdicts
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic verdicts --from-beginning
```

---

## 🎭 Understanding Agent Personalities

Each time you start an agent, it gets a **random personality**:

### Aggressive Prosecutor Example
```
aggressiveness: 0.85  ← Will interrupt and escalate often
patience: 0.25        ← Won't wait, acts immediately
```

### Patient Defender Example
```
patience: 0.90        ← Waits for prosecution first
thoroughness: 0.88    ← Long delays for preparation
```

### Strict Judge Example
```
aggressiveness: 0.60  ← Harsher verdicts
thoroughness: 0.92    ← Long deliberations
```

---

## 🔄 System Behavior Patterns

### Pattern 1: Argument Spam
```
Case loads → Prosecutor aggressive → Multiple arguments
→ Defense counters each → Judge gets overwhelmed
→ Judge delays verdict → More arguments arrive
→ Eventually Judge sanctions prosecutor
→ Prosecutor becomes less aggressive
```

### Pattern 2: Strategic Silence
```
Case arrives → Defense waits (thorough personality)
→ Prosecution argues → Defense still waiting
→ Prosecution argues again → Defense finally responds
→ Judge has asymmetric evidence → Interesting verdict
```

### Pattern 3: Escalation Loop
```
Prosecution argues → Defense counters
→ Prosecution escalates → Defense introduces late evidence
→ Prosecution escalates again → Judge requests clarification
→ Eventually Judge decides or sanctions
```

---

## 🛠️ Troubleshooting

### No agents acting?

Check Kafka is running:
```bash
# List topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Should see:
# cases
# prosecution_arguments
# defense_arguments
# courtroom_events
# verdicts
```

### Agents not using LLM?

You'll see: `💡 LLM Mode: Rule-based fallback`

To enable LLM:
```bash
# Start Ollama
ollama serve

# Pull model
ollama pull llama2

# Restart agents
```

### Too much chaos?

Adjust in `config.py`:
```python
AGENT_INTERRUPT_PROBABILITY = 0.1  # Reduce from 0.3
AGENT_ESCALATION_THRESHOLD = 0.9   # Increase from 0.7
```

---

## 📚 Next Steps

1. **Read the full docs**: [ADK_CHAOTIC_COURTROOM.md](ADK_CHAOTIC_COURTROOM.md)
2. **Experiment with personalities**: Edit personality ranges in agent files
3. **Create new tools**: Add tools in `adk/tools.py`
4. **Monitor metrics**: Track agent stats and decisions
5. **Scale up**: Run multiple prosecutors or defenders
6. **Implement persistence**: Save/load agent memories

---

## 🎯 Success Indicators

You'll know it's working when you see:

✅ Different outcomes for same case (run twice)
✅ Verdicts at different times (not instant)
✅ Multiple arguments per case
✅ Sanctions issued
✅ Agents skipping cases when overloaded
✅ "Agent DECIDES" / "Agent CHOOSES" logs
✅ Personality adjustments after sanctions
✅ Strategic delays and waiting

---

## 🔥 The Chaos is Real

This is **not** a simulation.

This is **true autonomous behavior** emerging from:
- Personality traits
- Memory and learning
- Decision-making under load
- Kafka event stream chaos
- Agent tool orchestration

**Welcome to the Chaotic Courtroom!** ⚖️

Have fun watching the agents argue, interrupt, escalate, and evolve! 🎭
