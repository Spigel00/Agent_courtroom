# 🏛️ Kafka Courtroom - Complete System

## 🎉 System Complete!

All components are built and working:

### 📊 Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    CASE PRODUCER                        │
│              (Publishes courtroom cases)                │
└────────────────────┬────────────────────────────────────┘
                     │
                     ▼
         ┌───────────────────────┐
         │   Topic: 'cases'      │
         │   (Event Log)         │
         └───────┬───────────────┘
                 │
        ┌────────┴────────┐
        ▼                 ▼
┌──────────────┐    ┌──────────────┐
│  PROSECUTOR  │    │   DEFENSE    │
│    AGENT     │    │    AGENT     │
└──────┬───────┘    └──────┬───────┘
       │                   │
       ▼                   ▼
┌────────────┐      ┌────────────┐
│prosecution_│      │ defense_   │
│ arguments  │      │ arguments  │
└──────┬─────┘      └──────┬─────┘
       │                   │
       └─────────┬─────────┘
                 ▼
         ┌──────────────┐
         │ JUDGE AGENT  │
         │ (Stateful)   │
         └──────┬───────┘
                ▼
         ┌──────────────┐
         │   verdicts   │
         └──────────────┘
```

### 🔑 Key Concepts Demonstrated

#### 1. **Event-Driven Architecture**
- Agents don't call each other
- Communication ONLY via Kafka topics
- Complete decoupling

#### 2. **Consumer Groups**
- `prosecutor-group`: Tracks prosecution progress
- `defense-group`: Tracks defense progress  
- `judge-group`: Tracks judge progress
- Each maintains independent offsets

#### 3. **Multiple Consumers, One Topic**
- Both prosecutor and defense read from `cases`
- Each gets ALL messages independently
- Kafka = LOG (not a queue!)

#### 4. **Stateful Stream Processing**
- Judge maintains in-memory state
- Waits for BOTH arguments before deciding
- Correlates events from multiple streams (JOIN operation)

#### 5. **Offset Tracking & Crash Recovery**
- Agents can restart without losing progress
- Kafka remembers last processed offset
- No duplicate processing

#### 6. **Asynchronous Processing**
- Agents process at their own pace
- No blocking
- Can handle out-of-order messages

---

## 🚀 Quick Start

### Start Kafka (if not running)
```bash
./start_zookeeper.sh  # Terminal 1
./start_kafka.sh      # Terminal 2
```

### Run All Agents
```bash
# Option 1: Run in separate terminals manually
source venv/bin/activate && python agents/prosecutor.py
source venv/bin/activate && python agents/defense.py
source venv/bin/activate && python agents/judge.py

# Option 2: Use the helper script
./run_all_agents.sh
```

### Publish Cases
```bash
# Publish sample cases
source venv/bin/activate && python producer/case_producer.py

# Or create your own
source venv/bin/activate && python producer/interactive_producer.py

# Or publish one quickly
source venv/bin/activate && python quick_case.py
```

### Monitor System
```bash
# View system status
python system_overview.py

# View specific topic
python view_topic.py cases
python view_topic.py prosecution_arguments
python view_topic.py defense_arguments
python view_topic.py verdicts

# Check consumer group offsets
python offset_tracker.py prosecutor-group cases
python offset_tracker.py defense-group cases
```

---

## 🧪 Experiments to Try

### 1. **Crash & Restart**
- Kill prosecutor agent (Ctrl+C)
- Publish new cases
- Restart prosecutor
- **Result**: Prosecutor only processes NEW cases (offset tracking!)

### 2. **Out-of-Order Processing**
- Start only Judge (not prosecutor/defense)
- Run prosecutor → arguments published
- Run defense → arguments published
- **Result**: Judge renders verdicts as arguments arrive

### 3. **Multiple Instances (Load Balancing)**
- Run TWO prosecutor agents with SAME consumer group
- Publish multiple cases
- **Result**: Kafka distributes cases between them automatically!

### 4. **Replay Old Cases**
```bash
# Delete consumer group offsets (resets to beginning)
kafka_2.13-3.6.1/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group prosecutor-group \
  --delete

# Restart prosecutor
# Result: Reprocesses ALL cases from offset 0!
```

### 5. **Add New Agent**
Create a "Logger" agent:
- Consumer group: `logger-group`
- Reads from: `verdicts`  
- Action: Logs all verdicts to file
- **Result**: Gets ALL verdicts without affecting Judge!

---

## 💡 Why Kafka? (The Big Picture)

### Without Kafka (Traditional Approach)

```
❌ REST API Architecture:
   Case Service → POST /prosecute → Prosecutor Service
                → POST /defend → Defense Service
                → POST /judge → Judge Service

Problems:
- Tight coupling (services know about each other)
- Synchronous (blocking calls)
- If one service is down, everything breaks
- No replay capability
- Hard to scale
- Lost messages if crashes occur
```

### With Kafka

```
✅ Event-Driven Architecture:
   Case Producer → [cases topic]
                     ↓
   Prosecutor ← reads ← produces → [prosecution_arguments]
   Defense ← reads ← produces → [defense_arguments]
                     ↓
   Judge ← reads both ← produces → [verdicts]

Benefits:
- Complete decoupling
- Asynchronous (non-blocking)
- Services can be down and catch up later
- Full replay capability
- Easy to scale (add more consumers)
- Guaranteed message delivery
- Time travel (replay old events)
```

---

## 📚 Real-World Applications

This same pattern powers:

1. **E-commerce Order Processing**
   - Orders → Payment → Inventory → Shipping
   - Each step is an independent service reading/writing to Kafka

2. **Fraud Detection**
   - Transaction events → Multiple ML models process independently
   - Results aggregated by decision engine

3. **Data Pipelines**
   - Raw data → Cleaner → Transformer → Multiple consumers
   - Analytics, ML training, dashboards all read same cleaned data

4. **Microservices Communication**
   - Services publish events, don't call each other
   - Event sourcing pattern

---

## 🎯 Interview Talking Points

After completing this project, you can confidently explain:

✅ **Event-driven vs Request-driven architecture**  
✅ **Kafka topics, partitions, and offsets**  
✅ **Consumer groups and load balancing**  
✅ **Stateful stream processing**  
✅ **Message persistence and replay**  
✅ **Decoupling and scalability**  
✅ **When to use Kafka vs traditional message queues**  

---

## 🔧 Troubleshooting

**Agents not processing messages?**
- Check Kafka is running: `pgrep -f kafka`
- View system status: `python system_overview.py`
- Check for errors in agent output

**Want to reset everything?**
```bash
# Stop Kafka
./stop_kafka.sh

# Delete data directories
rm -rf /tmp/zookeeper
rm -rf /tmp/kafka-logs

# Restart Kafka
./start_zookeeper.sh
./start_kafka.sh
```

---

## 🎓 Learning Resources

- [Kafka Official Docs](https://kafka.apache.org/documentation/)
- [Designing Event-Driven Systems (O'Reilly)](https://www.confluent.io/designing-event-driven-systems/)
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)

---

**Built with ❤️ as a learning project to truly understand Kafka**
