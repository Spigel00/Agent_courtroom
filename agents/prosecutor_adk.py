"""
Prosecutor Agent - TRUE Google ADK Implementation
==================================================

Autonomous agent that:
- Makes decisions about when/how to prosecute
- Can escalate charges
- Can interrupt/counter defense
- Has memory and personality
- Exhibits emergent behavior

NOT a simple Kafka consumer!
"""

from kafka import KafkaConsumer, KafkaProducer
import json
import time
from datetime import datetime
import sys
import os
import threading
import random

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from llm.llm_client import get_llm_client
from llm import prompts
from adk import Agent, Task
from adk.tools import (
    AnalyzeCaseTool,
    EscalateChargeTool,
    RespondToDefenseTool
)

BROKER = config.KAFKA_BROKER
INPUT_TOPIC = config.TOPIC_CASES
OUTPUT_TOPIC = config.TOPIC_PROSECUTION
CONSUMER_GROUP = config.CONSUMER_GROUP_PROSECUTOR


class AutonomousProsecutorAgent:
    """
    Google ADK Prosecutor Agent - Truly Autonomous
    
    This agent:
    - Decides whether to prosecute a case
    - Can prosecute the same case multiple times
    - Interrupts defense arguments
    - Escalates charges strategically
    - Learns from outcomes
    - Has personality that evolves
    """
    
    def __init__(self):
        print("⚖️  AUTONOMOUS PROSECUTOR AGENT (Google ADK) INITIALIZING...")
        print("=" * 70)
        
        # Initialize LLM
        llm = get_llm_client()
        
        # Create ADK Agent with personality
        personality = {
            'aggressiveness': random.uniform(0.6, 0.9),  # Naturally aggressive
            'patience': random.uniform(0.2, 0.4),  # Naturally impatient
            'thoroughness': random.uniform(0.5, 0.8),
            'adaptability': random.uniform(0.4, 0.7)
        }
        
        self.agent = Agent(
            name="Prosecutor-Alpha",
            role="Aggressive Prosecutor",
            llm_client=llm,
            system_prompt=prompts.PROSECUTOR_SYSTEM_PROMPT,
            personality=personality
        )
        
        # Kafka setup
        self.consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=[BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Also consume courtroom events to react to defense
        self.events_consumer = KafkaConsumer(
            config.TOPIC_COURTROOM_EVENTS,
            config.TOPIC_DEFENSE,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='latest',  # Only new events
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Add tools to agent
        self.agent.add_tool(AnalyzeCaseTool(self.producer))
        self.agent.add_tool(EscalateChargeTool(self.producer))
        self.agent.add_tool(RespondToDefenseTool(self.producer))
        
        print(f"✅ Autonomous Agent Ready!")
        print(f"   🤖 Name: {self.agent.name}")
        print(f"   🎭 Personality:")
        for trait, value in personality.items():
            print(f"      - {trait}: {value:.2f}")
        print(f"   🛠️  Tools: {list(self.agent.tools.keys())}")
        print("=" * 70)
        print()
    
    def process_case(self, case: dict):
        """
        Process a case - but agent DECIDES how
        
        Agent may:
        - Prosecute immediately
        - Wait for more information
        - Prosecute multiple times
        - Skip if overloaded
        """
        
        # Agent decides whether to act
        if not self.agent.should_act({'case_id': case['case_id'], 'type': 'new_case'}):
            print(f"⏭️  Agent CHOOSES to SKIP case {case['case_id']} (overloaded or uninterested)")
            return
        
        # Create task
        task = Task(
            task_id=f"prosecute_{case['case_id']}_{int(time.time())}",
            description=f"Prosecute {case['defendant']} for {case['charge']}",
            priority=int(self.agent.personality['aggressiveness'] * 10),
            context={'case': case}
        )
        
        self.agent.add_task(task)
        print(f"📋 Task added: {task.description} (Priority: {task.priority})")
    
    def process_defense_argument(self, defense_arg: dict):
        """
        React to defense arguments
        
        Agent decides:
        - Ignore it?
        - Counter immediately?
        - Escalate the case?
        """
        
        case_id = defense_arg['case_id']
        
        # Remember defense argument
        self.agent.memory.remember_short(f"defense_last_{case_id}", defense_arg)
        
        # Should we interrupt?
        interrupt_chance = (
            config.AGENT_INTERRUPT_PROBABILITY * 
            self.agent.personality['aggressiveness'] *
            (1 - self.agent.personality['patience'])
        )
        
        if random.random() < interrupt_chance:
            print(f"🔥 Agent CHOOSES to INTERRUPT defense for {case_id}!")
            
            # Decide how to respond
            options = [
                "counter_argue",
                "escalate_charge",
                "wait_and_observe"
            ]
            
            decision = self.agent.decide(
                f"Defense mitigation score: {defense_arg.get('mitigation_score', 5)}",
                options
            )
            
            if decision == "counter_argue":
                task = Task(
                    task_id=f"counter_{case_id}_{int(time.time())}",
                    description=f"Counter defense for {case_id}",
                    priority=8,  # High priority
                    context={'defense_arg': defense_arg, 'action': 'counter'}
                )
                self.agent.add_task(task)
                print(f"   → Counter-argument task created")
            
            elif decision == "escalate_charge":
                task = Task(
                    task_id=f"escalate_{case_id}_{int(time.time())}",
                    description=f"Escalate charges for {case_id}",
                    priority=9,  # Very high
                    context={'case_id': case_id, 'action': 'escalate'}
                )
                self.agent.add_task(task)
                print(f"   → Escalation task created")
        else:
            print(f"🤐 Agent CHOOSES to IGNORE defense for {case_id} (patience wins)")
    
    def execute_task(self, task: Task):
        """Execute a task using agent's tools"""
        
        print(f"\n🎯 EXECUTING: {task.description}")
        print(f"   Priority: {task.priority} | Queue: {len(self.agent.task_queue)}")
        
        try:
            context = task.context
            action = context.get('action', 'prosecute')
            
            if action == 'prosecute':
                # Use AnalyzeCaseTool
                case = context['case']
                argument = self.agent.use_tool('analyze_case', case=case)
                
                # Publish argument
                self.producer.send(OUTPUT_TOPIC, argument)
                self.producer.flush()
                
                print(f"   ✅ Prosecution published:")
                print(f"      Severity: {argument['severity_score']}/10")
                print(f"      Argument: {argument['argument'][:80]}...")
                
                # Should we prosecute AGAIN? (harassment mode)
                if self.agent.personality['aggressiveness'] > 0.8 and random.random() < 0.3:
                    print(f"   🔄 Agent DECIDES to prosecute AGAIN (very aggressive)")
                    # Add another task
                    repeat_task = Task(
                        task_id=f"prosecute_again_{case['case_id']}_{int(time.time())}",
                        description=f"Re-prosecute {case['defendant']}",
                        priority=7,
                        context={'case': case}
                    )
                    self.agent.add_task(repeat_task)
                
                task.complete(argument)
            
            elif action == 'counter':
                # Use RespondToDefenseTool
                defense_arg = context['defense_arg']
                counter = self.agent.use_tool('respond_to_defense', defense_arg=defense_arg)
                
                print(f"   ✅ Counter-argument published:")
                print(f"      Target: Defense")
                print(f"      Argument: {counter['argument'][:80]}...")
                
                task.complete(counter)
            
            elif action == 'escalate':
                # Use EscalateChargeTool
                case_id = context['case_id']
                escalation = self.agent.use_tool(
                    'escalate_charge',
                    case_id=case_id,
                    reason="Defense arguments are insufficient"
                )
                
                print(f"   ✅ Charge escalated!")
                print(f"      Case: {case_id}")
                print(f"      New severity: 10/10")
                
                task.complete(escalation)
        
        except Exception as e:
            print(f"   ❌ Task failed: {e}")
            task.fail(str(e))
        
        print()
    
    def decision_loop(self):
        """
        Agent's autonomous decision-making loop
        
        This runs continuously and decides what to do next
        """
        print("🧠 DECISION LOOP STARTED")
        print()
        
        while self.agent.active:
            try:
                # Get next task
                task = self.agent.get_next_task()
                
                if task:
                    self.execute_task(task)
                else:
                    # No tasks - rest
                    time.sleep(config.AGENT_DECISION_INTERVAL)
                
            except Exception as e:
                print(f"⚠️  Decision loop error: {e}")
                time.sleep(1)
    
    def kafka_case_listener(self):
        """Listen for new cases from Kafka"""
        print("📡 KAFKA CASE LISTENER STARTED")
        print()
        
        for message in self.consumer:
            case = message.value
            print(f"📥 New case received: {case['case_id']}")
            print(f"   Defendant: {case['defendant']}")
            print(f"   Charge: {case['charge']}")
            
            self.process_case(case)
    
    def kafka_events_listener(self):
        """Listen for courtroom events (defense, interrupts, etc.)"""
        print("📡 KAFKA EVENTS LISTENER STARTED")
        print()
        
        for message in self.events_consumer:
            event = message.value
            event_type = event.get('type', event.get('agent', 'unknown'))
            
            if event_type == 'defense' or 'defense' in event.get('agent', ''):
                print(f"👂 Defense argument detected: {event['case_id']}")
                self.process_defense_argument(event)
            
            elif event_type == 'sanction' and event.get('target') == self.agent.name:
                print(f"⚠️  SANCTIONED by judge! Reason: {event.get('reason')}")
                # Become slightly less aggressive
                self.agent.update_personality('aggressiveness', -0.1)
                print(f"   Personality adjusted: aggressiveness now {self.agent.personality['aggressiveness']:.2f}")
    
    def run(self):
        """Run the autonomous agent"""
        print("🚀 AUTONOMOUS AGENT ACTIVATED")
        print()
        
        # Start decision loop in thread
        decision_thread = threading.Thread(target=self.decision_loop, daemon=True)
        decision_thread.start()
        
        # Start events listener in thread
        events_thread = threading.Thread(target=self.kafka_events_listener, daemon=True)
        events_thread.start()
        
        # Main thread listens for cases
        try:
            self.kafka_case_listener()
        except KeyboardInterrupt:
            print("\n\n⚠️  Shutting down autonomous agent...")
            self.agent.active = False
        finally:
            self.consumer.close()
            self.events_consumer.close()
            self.producer.close()
            print("✅ Agent shutdown complete")
            print(f"\n📊 Final Stats:")
            print(json.dumps(self.agent.get_status(), indent=2))


def main():
    print()
    print("╔" + "═" * 68 + "╗")
    print("║" + " " * 15 + "⚖️  AUTONOMOUS PROSECUTOR AGENT" + " " * 22 + "║")
    print("║" + " " * 20 + "(Google ADK Implementation)" + " " * 20 + "║")
    print("╚" + "═" * 68 + "╝")
    print()
    print("🎭 AUTONOMOUS FEATURES:")
    print("   • True decision-making (not scripted)")
    print("   • Can prosecute same case multiple times")
    print("   • Interrupts and counters defense")
    print("   • Escalates charges strategically")
    print("   • Learns and adapts personality")
    print("   • Task prioritization and queue management")
    print()
    print("🧠 EMERGENT BEHAVIORS:")
    print("   • May ignore cases when overloaded")
    print("   • May harass defense with multiple arguments")
    print("   • Becomes more/less aggressive based on outcomes")
    print("   • Strategic silence or aggressive spam")
    print()
    
    agent = AutonomousProsecutorAgent()
    agent.run()


if __name__ == "__main__":
    main()
