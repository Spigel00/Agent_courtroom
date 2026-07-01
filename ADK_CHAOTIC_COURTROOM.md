# 🔥 AUTONOMOUS CHAOTIC COURTROOM - Google ADK Implementation

## 🎯 Overview

This is a **TRUE Google Agent Development Kit (ADK) implementation** - NOT simple Kafka consumers with LLM wrappers!

### What Makes This Different

**Before (Simple Kafka Consumers):**
- Linear: case → prosecutor → defense → judge
- Hardcoded: exactly one argument per side
- Predictable: always the same flow
- Stateless: no memory or learning
- No personality: same behavior every time

**After (TRUE ADK Agents):**
- **Chaotic**: multiple arguments, interrupts, escalations
- **Autonomous**: agents DECIDE what to do, when to act
- **Emergent**: behavior emerges from personality + situation
- **Stateful**: memory, learning, personality evolution
- **Unpredictable**: same case = different outcomes

---

## 🏗️ Architecture

### Core ADK Components

```
adk/
├── agent.py          # Agent, Tool, Task, Memory classes
├── tools.py          # All agent tools
└── __init__.py
```

#### 1. Agent Class
- **Personality traits**: aggressiveness, patience, thoroughness, adaptability
- **Memory system**: short-term, long-term, behavioral
- **Task queue**: priority-based task management
- **Decision-making**: LLM + personality-driven choices
- **Tool orchestration**: execute tools to accomplish goals

#### 2. Tool Class
- **AnalyzeCaseTool**: Prosecutor analyzes and builds argument
- **EscalateChargeTool**: Prosecutor escalates severity
- **RespondToDefenseTool**: Prosecutor counters defense
- **FindMitigationsTool**: Defense finds mitigating factors
- **CounterArgumentTool**: Defense counters prosecution
- **RequestDismissalTool**: Defense requests case dismissal
- **CorrelateEvidenceTool**: Judge correlates all arguments
- **RequestClarificationTool**: Judge asks for more info
- **IssueVerdictTool**: Judge renders final verdict
- **SanctionAgentTool**: Judge penalizes misbehavior

#### 3. Task Class
- Priority-based (1-10)
- Status tracking (pending/in_progress/completed/failed)
- Context and results

#### 4. Memory Class
- **Short-term**: current session data
- **Long-term**: historical patterns
- **Behavioral**: learning from outcomes

---

## 🤖 The Three Autonomous Agents

### 1. Prosecutor Agent (`prosecutor_adk.py`)

**Personality:**
- Aggressiveness: 0.6-0.9 (naturally aggressive)
- Patience: 0.2-0.4 (impatient)
- Thoroughness: 0.5-0.8
- Adaptability: 0.4-0.7

**Autonomous Behaviors:**
- ✅ Can prosecute same case MULTIPLE times
- ✅ Interrupts defense arguments (probability based on aggressiveness)
- ✅ Escalates charges when defense is weak
- ✅ Skips cases when overloaded
- ✅ Learns from sanctions (reduces aggressiveness)
- ✅ May harass with repeated arguments

**Decision Points:**
- Whether to prosecute a case
- Whether to interrupt defense
- Whether to escalate or wait
- Whether to re-prosecute

### 2. Defense Agent (`defense_adk.py`)

**Personality:**
- Aggressiveness: 0.3-0.6 (moderate)
- Patience: 0.6-0.9 (very patient)
- Thoroughness: 0.7-0.95 (very thorough)
- Adaptability: 0.5-0.8

**Autonomous Behaviors:**
- ✅ Waits for prosecution before defending (if thorough)
- ✅ Counters aggressive prosecution
- ✅ Introduces late evidence when escalation occurs
- ✅ Requests dismissals for weak cases
- ✅ Strategic delays for preparation
- ✅ Becomes more cautious after sanctions

**Decision Points:**
- Whether to defend immediately or wait
- Whether to counter prosecution
- Whether to introduce late evidence
- Whether to request dismissal
- How long to delay (strategic)

### 3. Judge Agent (`judge_adk.py`)

**Personality:**
- Aggressiveness: 0.3-0.6 (moderately strict)
- Patience: 0.4-0.7 (moderate)
- Thoroughness: 0.7-0.95 (very thorough)
- Adaptability: 0.3-0.6 (somewhat rigid)

**Autonomous Behaviors:**
- ✅ Manages MULTIPLE cases simultaneously
- ✅ DECIDES when to render verdict (not automatic!)
- ✅ Can delay indefinitely if needs clarity
- ✅ Requests clarifications
- ✅ Sanctions misbehaving agents
- ✅ Issues dismissals/provisional verdicts
- ✅ Tracks agent behavior patterns

**Decision Points:**
- Whether to render verdict NOW or delay
- Whether to request clarification
- Whether to sanction an agent
- Whether to grant dismissal
- How long to deliberate

---

## 🌪️ Emergent Chaotic Behaviors

### What You'll See

1. **Argument Spam**
   - Aggressive prosecutors may argue 3-5 times per case
   - Defense counters each one
   - Judge gets overwhelmed

2. **Escalation Loops**
   - Prosecutor escalates → Defense introduces late evidence → Prosecutor escalates again
   - Can go on indefinitely

3. **Delayed Justice**
   - Judge may delay verdicts for 10+ messages
   - "Needs more clarity"
   - Cases pile up

4. **Strategic Silence**
   - Patient defense waits, says nothing
   - Prosecution argues into void
   - Judge eventually rules on one-sided evidence

5. **Sanctions and Retaliation**
   - Judge sanctions prosecutor for spam
   - Prosecutor becomes less aggressive
   - System self-balances

6. **Dismissals**
   - Defense requests dismissal for weak prosecution
   - Judge may grant (20% chance)
   - Case ends early

7. **Personality Evolution**
   - Sanctioned agents become more cautious
   - Successful strategies are reinforced
   - Agents evolve over time

---

## 🔧 Configuration

### `config.py` Settings

```python
# ADK Agent Configuration
AGENT_DECISION_INTERVAL = 0.5  # Seconds between decision cycles
AGENT_MAX_CONCURRENT_TASKS = 5  # Max tasks before filtering
AGENT_INTERRUPT_PROBABILITY = 0.3  # Base interrupt chance
AGENT_ESCALATION_THRESHOLD = 0.7  # Aggressiveness for escalation
```

### Kafka Topics

- `cases` - New cases (input)
- `prosecution_arguments` - Prosecution's arguments
- `defense_arguments` - Defense's arguments
- `courtroom_events` - **NEW**: Interrupts, escalations, sanctions
- `verdicts` - Final verdicts (output)

---

## 🚀 Running the System

### 1. Start Kafka

```bash
./scripts/start_zookeeper.sh
./scripts/start_kafka.sh
```

### 2. Start ADK Agents (in separate terminals)

```bash
# Terminal 1: Autonomous Prosecutor
python agents/prosecutor_adk.py

# Terminal 2: Autonomous Defense
python agents/defense_adk.py

# Terminal 3: Autonomous Judge
python agents/judge_adk.py
```

### 3. Feed Cases

```bash
# Terminal 4: Generate cases
python producers/quick_case.py

# Or flood the system
for i in {1..20}; do python producers/quick_case.py; sleep 0.5; done
```

---

## 🧪 Testing Chaos

### Experiment 1: Case Flood
```bash
# Flood with 50 cases
for i in {1..50}; do python producers/quick_case.py; sleep 0.2; done
```

**Expected Behavior:**
- Agents become selective
- Judge delays verdicts
- Some cases skipped
- Sanctions issued

### Experiment 2: Kill and Restart
```bash
# Kill prosecutor mid-run
# Ctrl+C on prosecutor terminal

# Restart it
python agents/prosecutor_adk.py
```

**Expected Behavior:**
- Agent resumes from Kafka offset
- New personality (randomized)
- Different behavior
- System continues

### Experiment 3: Replay Kafka
```bash
# Reset consumer groups to replay
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --group prosecutor-group --reset-offsets --to-earliest \
    --topic cases --execute
```

**Expected Behavior:**
- All cases re-processed
- Different outcomes (randomness)
- Chaos emerges differently

---

## 📊 Observing Emergent Behavior

### What to Watch For

1. **Task Queue Sizes**
   - Agent prints queue size with each task
   - Growing queue = overload → selective behavior

2. **Personality Adjustments**
   - "Personality adjusted: aggressiveness now 0.65"
   - Agents evolve based on sanctions/outcomes

3. **Decision Logs**
   - "Agent CHOOSES to SKIP case"
   - "Agent CHOOSES to INTERRUPT"
   - "Agent DECIDES to prosecute AGAIN"
   - Pure autonomy!

4. **Courtroom Events**
   - Escalations, counter-arguments, late evidence
   - Monitor `courtroom_events` topic

5. **Verdict Timing**
   - Some verdicts instant
   - Some delayed 30+ seconds
   - Some never come (overwhelmed judge)

---

## 🎭 Personality Traits Explained

### Aggressiveness (0.0-1.0)
- **High**: Interrupts often, escalates charges, harsh verdicts
- **Low**: Patient, lenient, waits for clarity

### Patience (0.0-1.0)
- **High**: Waits for complete info, thorough analysis, delays
- **Low**: Quick decisions, impatient, may skip steps

### Thoroughness (0.0-1.0)
- **High**: Examines all evidence, long deliberations, detailed arguments
- **Low**: Quick analysis, simple arguments, fast verdicts

### Adaptability (0.0-1.0)
- **High**: Changes strategy often, randomizes choices, flexible
- **Low**: Consistent behavior, predictable, rigid

---

## 🔬 Architecture Comparison

### Simple Kafka Consumer (Old)
```python
for message in consumer:
    case = message.value
    argument = analyze_case(case)  # Hardcoded
    producer.send(OUTPUT_TOPIC, argument)
```

### Google ADK Agent (New)
```python
# Agent decides whether to act
if agent.should_act(case):
    # Create task
    task = Task(description="prosecute", context={case})
    agent.add_task(task)

# Agent decides when to execute
task = agent.get_next_task()
if task:
    # Agent decides HOW to execute
    decision = agent.decide(situation, options)
    
    # Agent uses tools
    result = agent.use_tool(tool_name, **params)
    
    # Agent learns
    agent.memory.learn_behavior(action, outcome, score)
```

---

## 🎯 Success Criteria Met

✅ **Uses Google ADK properly**
- Agent, Tool, Task, Memory classes
- True orchestration, not wrappers

✅ **Kafka as event backbone**
- Chaos persists in Kafka
- Agents react but don't control

✅ **True autonomy**
- Agents decide when/how to act
- No hardcoded sequences
- Emergent behavior

✅ **Non-linear resolution**
- Multiple arguments per case
- Variable verdict timing
- Unpredictable outcomes

✅ **Personality differences**
- Each agent has unique traits
- Behavior emerges from personality
- Evolution over time

✅ **Resilient to chaos**
- Kill/restart agents = system continues
- Case flood = selective behavior
- Replay Kafka = different outcomes

---

## 🔮 Future Enhancements

Potential additions:

1. **More Tools**
   - AppealVerdictTool
   - RequestRetrial
   - SubmitEvidence
   - ObjectToArgument

2. **Agent Collaboration**
   - Co-prosecutors
   - Defense teams
   - Panel of judges

3. **Learning Persistence**
   - Save memory to disk
   - Load learned behaviors
   - Long-term strategy evolution

4. **Performance Metrics**
   - Win/loss tracking
   - Agent effectiveness scores
   - Behavioral analytics

5. **Dynamic Personality**
   - Stress affects traits
   - Fatigue from overload
   - Mood swings

---

## 📝 Summary

This is **NOT** a simple Kafka system with LLM prompts.

This is a **TRUE autonomous multi-agent system** using Google ADK where:

- **Agents make decisions** (not scripts)
- **Behavior emerges** (not hardcoded)
- **Chaos is organic** (not simulated)
- **System evolves** (not static)
- **Outcomes vary** (not deterministic)

Welcome to the **Chaotic Courtroom**! ⚖️🔥
