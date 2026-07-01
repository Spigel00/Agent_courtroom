"""
Defense Agent - TRUE Google ADK Implementation
================================================

Autonomous agent that:
- Strategically defends cases
- Can introduce late evidence
- Counters prosecution
- Requests dismissals
- Has memory and evolving personality

Exhibits EMERGENT defensive behavior!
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
    FindMitigationsTool,
    CounterArgumentTool,
    RequestDismissalTool
)

BROKER = config.KAFKA_BROKER
INPUT_TOPIC = config.TOPIC_CASES
OUTPUT_TOPIC = config.TOPIC_DEFENSE
CONSUMER_GROUP = config.CONSUMER_GROUP_DEFENSE


class AutonomousDefenseAgent:
    """
    Google ADK Defense Agent - Truly Autonomous
    
    This agent:
    - Decides when/how to defend
    - Can introduce late evidence
    - Counters prosecution aggressively
    - Requests dismissals strategically
    - Learns defensive patterns
    - Personality evolves based on wins/losses
    """
    
    def __init__(self):
        print("🛡️  AUTONOMOUS DEFENSE AGENT (Google ADK) INITIALIZING...")
        print("=" * 70)
        
        # Initialize LLM
        llm = get_llm_client()
        
        # Create ADK Agent with defensive personality
        personality = {
            'aggressiveness': random.uniform(0.3, 0.6),  # Moderately aggressive
            'patience': random.uniform(0.6, 0.9),  # Very patient
            'thoroughness': random.uniform(0.7, 0.95),  # Very thorough
            'adaptability': random.uniform(0.5, 0.8)  # Adaptive
        }
        
        self.agent = Agent(
            name="Defense-Omega",
            role="Strategic Defense Attorney",
            llm_client=llm,
            system_prompt=prompts.DEFENSE_SYSTEM_PROMPT,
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
        
        # Listen to prosecution and events
        self.events_consumer = KafkaConsumer(
            config.TOPIC_COURTROOM_EVENTS,
            config.TOPIC_PROSECUTION,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Add tools
        self.agent.add_tool(FindMitigationsTool(self.producer))
        self.agent.add_tool(CounterArgumentTool(self.producer))
        self.agent.add_tool(RequestDismissalTool(self.producer))
        
        print(f"✅ Autonomous Agent Ready!")
        print(f"   🤖 Name: {self.agent.name}")
        print(f"   🎭 Personality:")
        for trait, value in personality.items():
            print(f"      - {trait}: {value:.2f}")
        print(f"   🛠️  Tools: {list(self.agent.tools.keys())}")
        print("=" * 70)
        print()
    
    def process_case(self, case: dict):
        """Process case - agent decides strategy"""
        
        # Strategic decision: defend immediately or wait?
        if self.agent.personality['thoroughness'] > 0.7:
            # Thorough agents wait to see prosecution first
            print(f"🤔 Agent CHOOSES to WAIT for prosecution before defending {case['case_id']}")
            self.agent.memory.remember_short(f"pending_defense_{case['case_id']}", case)
            return
        
        # Immediate defense
        if not self.agent.should_act({'case_id': case['case_id'], 'type': 'new_case'}):
            print(f"⏭️  Agent CHOOSES to SKIP defense of {case['case_id']}")
            return
        
        task = Task(
            task_id=f"defend_{case['case_id']}_{int(time.time())}",
            description=f"Defend {case['defendant']}",
            priority=int(self.agent.personality['patience'] * 10),
            context={'case': case, 'action': 'defend'}
        )
        
        self.agent.add_task(task)
        print(f"📋 Defense task added: {task.description}")
    
    def process_prosecution_argument(self, prosecution_arg: dict):
        """React to prosecution - counter or accept"""
        
        case_id = prosecution_arg['case_id']
        severity = prosecution_arg.get('severity_score', 5)
        
        # Remember prosecution
        self.agent.memory.remember_short(f"prosecution_{case_id}", prosecution_arg)
        
        # Now defend if we were waiting
        pending_case = self.agent.memory.recall(f"pending_defense_{case_id}")
        if pending_case:
            print(f"📢 Prosecution seen! Now defending {case_id}")
            task = Task(
                task_id=f"defend_{case_id}_{int(time.time())}",
                description=f"Defend {pending_case['defendant']} (after seeing prosecution)",
                priority=7,
                context={'case': pending_case, 'action': 'defend'}
            )
            self.agent.add_task(task)
        
        # Should we counter the prosecution?
        counter_threshold = 0.5 - (self.agent.personality['patience'] * 0.3)
        
        if severity >= 7 and random.random() < counter_threshold:
            print(f"⚔️  Agent CHOOSES to COUNTER prosecution (severity {severity})")
            
            task = Task(
                task_id=f"counter_{case_id}_{int(time.time())}",
                description=f"Counter prosecution for {case_id}",
                priority=8,
                context={'prosecution_arg': prosecution_arg, 'action': 'counter'}
            )
            self.agent.add_task(task)
        
        # Should we request dismissal?
        if severity <= 3 and self.agent.personality['aggressiveness'] > 0.5:
            print(f"⚖️  Agent sees WEAK prosecution - considering dismissal request")
            
            if random.random() < 0.4:
                task = Task(
                    task_id=f"dismissal_{case_id}_{int(time.time())}",
                    description=f"Request dismissal for {case_id}",
                    priority=9,
                    context={'case_id': case_id, 'action': 'dismiss'}
                )
                self.agent.add_task(task)
    
    def process_courtroom_event(self, event: dict):
        """React to courtroom events"""
        
        event_type = event.get('type')
        case_id = event.get('case_id')
        
        if event_type == 'escalation':
            print(f"🔥 Prosecution ESCALATED {case_id}!")
            # Respond with late evidence
            if random.random() < 0.6:
                print(f"   → Agent introduces LATE EVIDENCE")
                task = Task(
                    task_id=f"late_evidence_{case_id}_{int(time.time())}",
                    description=f"Introduce late evidence for {case_id}",
                    priority=10,  # Highest priority
                    context={'case_id': case_id, 'action': 'late_evidence'}
                )
                self.agent.add_task(task)
        
        elif event_type == 'sanction' and event.get('target') == self.agent.name:
            print(f"⚠️  SANCTIONED! Reason: {event.get('reason')}")
            # Become more cautious
            self.agent.update_personality('aggressiveness', -0.15)
            self.agent.update_personality('patience', 0.1)
    
    def execute_task(self, task: Task):
        """Execute defensive tasks"""
        
        print(f"\n🎯 EXECUTING: {task.description}")
        print(f"   Priority: {task.priority} | Queue: {len(self.agent.task_queue)}")
        
        try:
            context = task.context
            action = context.get('action')
            
            if action == 'defend':
                case = context['case']
                argument = self.agent.use_tool('find_mitigations', case=case)
                
                self.producer.send(OUTPUT_TOPIC, argument)
                self.producer.flush()
                
                print(f"   ✅ Defense published:")
                print(f"      Mitigation: {argument['mitigation_score']}/10")
                print(f"      Argument: {argument['argument'][:80]}...")
                
                task.complete(argument)
            
            elif action == 'counter':
                prosecution_arg = context['prosecution_arg']
                counter = self.agent.use_tool('counter_argument', prosecution_arg=prosecution_arg)
                
                print(f"   ✅ Counter-argument published")
                print(f"      Against: Prosecution")
                
                task.complete(counter)
            
            elif action == 'dismiss':
                case_id = context['case_id']
                dismissal = self.agent.use_tool(
                    'request_dismissal',
                    case_id=case_id,
                    reason="Insufficient evidence and weak prosecution"
                )
                
                print(f"   ✅ Dismissal requested for {case_id}")
                
                task.complete(dismissal)
            
            elif action == 'late_evidence':
                # Introduce new defense argument
                case_id = context['case_id']
                
                # Create a late evidence argument
                late_arg = {
                    'case_id': case_id,
                    'agent': self.agent.name,
                    'type': 'late_evidence',
                    'argument': "New evidence shows mitigating circumstances",
                    'mitigation_score': 9,
                    'timestamp': datetime.now().isoformat()
                }
                
                self.producer.send(OUTPUT_TOPIC, late_arg)
                self.producer.send(config.TOPIC_COURTROOM_EVENTS, late_arg)
                self.producer.flush()
                
                print(f"   ✅ Late evidence introduced!")
                
                task.complete(late_arg)
        
        except Exception as e:
            print(f"   ❌ Task failed: {e}")
            task.fail(str(e))
        
        print()
    
    def decision_loop(self):
        """Autonomous decision loop"""
        print("🧠 DECISION LOOP STARTED")
        print()
        
        while self.agent.active:
            try:
                task = self.agent.get_next_task()
                
                if task:
                    # Strategic delay for thoroughness
                    if self.agent.personality['thoroughness'] > 0.8:
                        delay = random.uniform(0.5, 2.0)
                        print(f"⏱️  Strategic delay: {delay:.1f}s (thorough preparation)")
                        time.sleep(delay)
                    
                    self.execute_task(task)
                else:
                    time.sleep(config.AGENT_DECISION_INTERVAL)
            
            except Exception as e:
                print(f"⚠️  Decision loop error: {e}")
                time.sleep(1)
    
    def kafka_case_listener(self):
        """Listen for cases"""
        print("📡 KAFKA CASE LISTENER STARTED")
        print()
        
        for message in self.consumer:
            case = message.value
            print(f"📥 Case to defend: {case['case_id']}")
            self.process_case(case)
    
    def kafka_events_listener(self):
        """Listen for prosecution and events"""
        print("📡 KAFKA EVENTS LISTENER STARTED")
        print()
        
        for message in self.events_consumer:
            event = message.value
            event_type = event.get('type', event.get('agent', 'unknown'))
            
            if event_type == 'prosecution' or 'prosecution' in event.get('agent', '').lower():
                print(f"👂 Prosecution detected: {event['case_id']}")
                self.process_prosecution_argument(event)
            
            elif event_type in ['escalation', 'sanction', 'clarification_request']:
                self.process_courtroom_event(event)
    
    def run(self):
        """Run autonomous agent"""
        print("🚀 AUTONOMOUS DEFENSE AGENT ACTIVATED")
        print()
        
        decision_thread = threading.Thread(target=self.decision_loop, daemon=True)
        decision_thread.start()
        
        events_thread = threading.Thread(target=self.kafka_events_listener, daemon=True)
        events_thread.start()
        
        try:
            self.kafka_case_listener()
        except KeyboardInterrupt:
            print("\n\n⚠️  Shutting down...")
            self.agent.active = False
        finally:
            self.consumer.close()
            self.events_consumer.close()
            self.producer.close()
            print("✅ Defense agent shutdown")
            print(f"\n📊 Final Stats:")
            print(json.dumps(self.agent.get_status(), indent=2))


def main():
    print()
    print("╔" + "═" * 68 + "╗")
    print("║" + " " * 17 + "🛡️  AUTONOMOUS DEFENSE AGENT" + " " * 23 + "║")
    print("║" + " " * 20 + "(Google ADK Implementation)" + " " * 20 + "║")
    print("╚" + "═" * 68 + "╝")
    print()
    print("🎭 AUTONOMOUS FEATURES:")
    print("   • Strategic decision-making")
    print("   • Waits for prosecution (if thorough)")
    print("   • Counters aggressive prosecution")
    print("   • Introduces late evidence")
    print("   • Requests dismissals for weak cases")
    print("   • Learns and adapts")
    print()
    print("🧠 EMERGENT BEHAVIORS:")
    print("   • May wait or act immediately")
    print("   • Strategic delays for preparation")
    print("   • Aggressive counters vs. silent acceptance")
    print("   • Personality evolution based on sanctions")
    print()
    
    agent = AutonomousDefenseAgent()
    agent.run()


if __name__ == "__main__":
    main()
