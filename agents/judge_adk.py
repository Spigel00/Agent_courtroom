"""
Judge Agent - TRUE Google ADK Implementation
=============================================

Most complex autonomous agent:
- Manages multiple active cases
- Can delay verdicts
- Requests clarifications
- Sanctions misbehaving agents
- Issues provisional/split verdicts
- Exhibits judicial personality

TRUE chaos coordinator!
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
    CorrelateEvidenceTool,
    RequestClarificationTool,
    IssueVerdictTool,
    SanctionAgentTool
)

BROKER = config.KAFKA_BROKER
CONSUMER_GROUP = config.CONSUMER_GROUP_JUDGE


class AutonomousJudgeAgent:
    """
    Google ADK Judge Agent - Overloaded and Chaotic
    
    This agent:
    - Manages MULTIPLE active cases simultaneously
    - Decides when to render verdicts (not automatic!)
    - Can delay indefinitely if overwhelmed
    - Requests clarifications when confused
    - Sanctions noisy agents
    - Issues provisional/split verdicts
    - Personality affects verdict strictness
    """
    
    def __init__(self):
        print("⚖️  AUTONOMOUS JUDGE AGENT (Google ADK) INITIALIZING...")
        print("=" * 70)
        
        # Initialize LLM
        llm = get_llm_client()
        
        # Create ADK Agent with judicial personality
        personality = {
            'aggressiveness': random.uniform(0.3, 0.6),  # Moderately strict
            'patience': random.uniform(0.4, 0.7),  # Moderate patience
            'thoroughness': random.uniform(0.7, 0.95),  # Very thorough
            'adaptability': random.uniform(0.3, 0.6)  # Somewhat rigid
        }
        
        self.agent = Agent(
            name="Judge-Sigma",
            role="Overloaded Impartial Judge",
            llm_client=llm,
            system_prompt=prompts.JUDGE_SYSTEM_PROMPT,
            personality=personality
        )
        
        # Kafka setup
        self.producer = KafkaProducer(
            bootstrap_servers=[BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Listen to ALL courtroom activity
        self.consumer = KafkaConsumer(
            config.TOPIC_PROSECUTION,
            config.TOPIC_DEFENSE,
            config.TOPIC_COURTROOM_EVENTS,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Add tools
        self.agent.add_tool(CorrelateEvidenceTool())
        self.agent.add_tool(RequestClarificationTool(self.producer))
        self.agent.add_tool(IssueVerdictTool(self.producer))
        self.agent.add_tool(SanctionAgentTool(self.producer))
        
        # Track agent behavior (for sanctions)
        self.agent_behavior = {
            'Prosecutor-Alpha': {'interrupts': 0, 'escalations': 0},
            'Defense-Omega': {'late_evidence': 0, 'dismissal_requests': 0}
        }
        
        print(f"✅ Autonomous Judge Ready!")
        print(f"   🤖 Name: {self.agent.name}")
        print(f"   🎭 Personality:")
        for trait, value in personality.items():
            print(f"      - {trait}: {value:.2f}")
        print(f"   🛠️  Tools: {list(self.agent.tools.keys())}")
        print("=" * 70)
        print()
    
    def process_prosecution_argument(self, prosecution_arg: dict):
        """Track prosecution argument"""
        case_id = prosecution_arg['case_id']
        
        # Store argument
        existing = self.agent.memory.recall(f"prosecution_{case_id}") or []
        if not isinstance(existing, list):
            existing = [existing]
        existing.append(prosecution_arg)
        self.agent.memory.remember_short(f"prosecution_{case_id}", existing)
        
        # Track start time
        if not self.agent.memory.recall(f"started_{case_id}_time"):
            self.agent.memory.remember_short(f"started_{case_id}_time", datetime.now())
        
        print(f"📋 Prosecution logged for {case_id} (Total: {len(existing)})")
        
        # Multiple prosecutions = harassment?
        if len(existing) > 2:
            print(f"⚠️  Prosecution submitted {len(existing)} arguments - considering sanction")
            if random.random() < 0.4:
                self.sanction_agent('Prosecutor-Alpha', 'excessive arguments')
        
        # Check if ready to judge
        self.consider_verdict(case_id)
    
    def process_defense_argument(self, defense_arg: dict):
        """Track defense argument"""
        case_id = defense_arg['case_id']
        
        existing = self.agent.memory.recall(f"defense_{case_id}") or []
        if not isinstance(existing, list):
            existing = [existing]
        existing.append(defense_arg)
        self.agent.memory.remember_short(f"defense_{case_id}", existing)
        
        print(f"📋 Defense logged for {case_id} (Total: {len(existing)})")
        
        # Check if ready to judge
        self.consider_verdict(case_id)
    
    def process_courtroom_event(self, event: dict):
        """Process various courtroom events"""
        event_type = event.get('type')
        agent_name = event.get('agent', 'unknown')
        case_id = event.get('case_id')
        
        # Track events
        existing = self.agent.memory.recall(f"events_{case_id}") or []
        if not isinstance(existing, list):
            existing = [existing] if existing else []
        existing.append(event)
        self.agent.memory.remember_short(f"events_{case_id}", existing)
        
        print(f"🔔 Event: {event_type} from {agent_name} for {case_id}")
        
        # Update behavior tracking
        if agent_name in self.agent_behavior:
            if event_type == 'escalation':
                self.agent_behavior[agent_name]['escalations'] += 1
            elif event_type == 'counter_argument':
                self.agent_behavior[agent_name]['interrupts'] += 1
            elif event_type == 'late_evidence':
                self.agent_behavior[agent_name]['late_evidence'] += 1
            elif event_type == 'dismissal_request':
                self.agent_behavior[agent_name]['dismissal_requests'] += 1
        
        # Decide how to react
        if event_type == 'escalation':
            print(f"   → Judge notes escalation")
            # May request clarification
            if self.agent.personality['thoroughness'] > 0.8 and random.random() < 0.5:
                self.request_clarification(case_id, 'prosecution', "Explain basis for escalation")
        
        elif event_type == 'late_evidence':
            print(f"   → Late evidence! Judge may be annoyed")
            # Reduce patience with defense
            if random.random() < 0.3:
                self.sanction_agent(agent_name, 'late evidence submission')
        
        elif event_type == 'dismissal_request':
            print(f"   → Dismissal requested")
            # Consider it
            if random.random() < 0.2:
                print(f"   → Judge GRANTS dismissal!")
                self.issue_verdict_now(case_id, verdict_type='DISMISSED')
    
    def consider_verdict(self, case_id: str):
        """
        Decide whether to render verdict NOW
        
        This is the core of judicial autonomy!
        """
        
        prosecution = self.agent.memory.recall(f"prosecution_{case_id}")
        defense = self.agent.memory.recall(f"defense_{case_id}")
        events = self.agent.memory.recall(f"events_{case_id}") or []
        
        # Do we have both?
        has_both = prosecution and defense
        
        if not has_both:
            return  # Not ready
        
        # Decide whether to judge NOW
        situation = f"""
Case {case_id}:
- Prosecution arguments: {len(prosecution) if isinstance(prosecution, list) else 1}
- Defense arguments: {len(defense) if isinstance(defense, list) else 1}
- Courtroom events: {len(events) if isinstance(events, list) else 0}
- Current queue: {len(self.agent.task_queue)} cases
"""
        
        options = [
            "render_verdict_now",
            "delay_for_clarity",
            "request_more_info",
            "wait_for_settlement"
        ]
        
        decision = self.agent.decide(situation, options)
        
        print(f"\n🤔 Judge DECIDES for {case_id}: {decision}")
        
        if decision == "render_verdict_now":
            # Create verdict task
            task = Task(
                task_id=f"verdict_{case_id}_{int(time.time())}",
                description=f"Render verdict for {case_id}",
                priority=5 + int(self.agent.personality['thoroughness'] * 5),
                context={
                    'case_id': case_id,
                    'action': 'verdict',
                    'prosecution': prosecution,
                    'defense': defense
                }
            )
            self.agent.add_task(task)
        
        elif decision == "delay_for_clarity":
            print(f"   → Case {case_id} DELAYED (needs more clarity)")
            # Do nothing - just wait
        
        elif decision == "request_more_info":
            print(f"   → Requesting clarification")
            target = 'prosecution' if random.random() < 0.5 else 'defense'
            self.request_clarification(case_id, target, "Please provide additional context")
        
        elif decision == "wait_for_settlement":
            print(f"   → Waiting for possible settlement")
            # Do nothing
    
    def request_clarification(self, case_id: str, target: str, question: str):
        """Request clarification"""
        task = Task(
            task_id=f"clarify_{case_id}_{int(time.time())}",
            description=f"Request clarification from {target}",
            priority=7,
            context={
                'action': 'clarify',
                'case_id': case_id,
                'target': target,
                'question': question
            }
        )
        self.agent.add_task(task)
    
    def sanction_agent(self, agent_name: str, reason: str):
        """Sanction misbehaving agent"""
        task = Task(
            task_id=f"sanction_{agent_name}_{int(time.time())}",
            description=f"Sanction {agent_name}",
            priority=8,
            context={
                'action': 'sanction',
                'target_agent': agent_name,
                'reason': reason
            }
        )
        self.agent.add_task(task)
    
    def issue_verdict_now(self, case_id: str, verdict_type: str = 'STANDARD'):
        """Immediately issue verdict"""
        task = Task(
            task_id=f"verdict_{case_id}_{int(time.time())}",
            description=f"Issue {verdict_type} verdict for {case_id}",
            priority=10,
            context={
                'case_id': case_id,
                'action': 'verdict',
                'verdict_type': verdict_type,
                'prosecution': self.agent.memory.recall(f"prosecution_{case_id}"),
                'defense': self.agent.memory.recall(f"defense_{case_id}")
            }
        )
        self.agent.add_task(task)
    
    def execute_task(self, task: Task):
        """Execute judicial tasks"""
        
        print(f"\n⚖️  EXECUTING: {task.description}")
        print(f"   Priority: {task.priority} | Queue: {len(self.agent.task_queue)}")
        
        try:
            context = task.context
            action = context.get('action')
            
            if action == 'verdict':
                case_id = context['case_id']
                prosecution = context.get('prosecution', [])
                defense = context.get('defense', [])
                verdict_type = context.get('verdict_type', 'STANDARD')
                
                if verdict_type == 'DISMISSED':
                    # Simple dismissal
                    verdict = self.agent.use_tool(
                        'issue_verdict',
                        case_id=case_id,
                        decision='DISMISSED',
                        reasoning='Case dismissed upon defense request',
                        penalty='None',
                        final_score=0.0
                    )
                else:
                    # Full deliberation
                    # Use correlation tool
                    correlation = self.agent.use_tool('correlate_evidence', case_id=case_id)
                    
                    # Get latest arguments
                    latest_prosecution = prosecution[-1] if isinstance(prosecution, list) else prosecution
                    latest_defense = defense[-1] if isinstance(defense, list) else defense
                    
                    # Reason about verdict
                    prompt = f"""Render verdict:
                    
Prosecution severity: {latest_prosecution.get('severity_score', 5)}
Defense mitigation: {latest_defense.get('mitigation_score', 5)}

Complexity: {correlation.get('complexity', 2)}
Total prosecution args: {correlation.get('prosecution_count', 1)}
Total defense args: {correlation.get('defense_count', 1)}

Your strictness: {self.agent.personality['aggressiveness']}
Your thoroughness: {self.agent.personality['thoroughness']}

Provide: Decision, Penalty, Final Score (0-10)"""
                    
                    reasoning = self.agent.reason(prompt)
                    
                    # Calculate score based on personality
                    base_score = (
                        latest_prosecution.get('severity_score', 5) * self.agent.personality['aggressiveness'] +
                        (10 - latest_defense.get('mitigation_score', 5)) * (1 - self.agent.personality['patience'])
                    ) / 2
                    
                    final_score = max(0, min(10, base_score))
                    
                    # Determine decision
                    if final_score >= 7:
                        decision = "GUILTY - Severe violation"
                        penalty = "Formal disciplinary action"
                    elif final_score >= 5:
                        decision = "GUILTY - Moderate violation"
                        penalty = "Written warning + training"
                    elif final_score >= 3:
                        decision = "MINOR VIOLATION"
                        penalty = "Verbal warning"
                    else:
                        decision = "DISMISSED"
                        penalty = "None"
                    
                    verdict = self.agent.use_tool(
                        'issue_verdict',
                        case_id=case_id,
                        decision=decision,
                        reasoning=reasoning if reasoning else "Balanced consideration of arguments",
                        penalty=penalty,
                        final_score=final_score
                    )
                
                print(f"   ✅ VERDICT ISSUED:")
                print(f"      Decision: {verdict['decision']}")
                print(f"      Score: {verdict['final_score']}/10")
                
                task.complete(verdict)
            
            elif action == 'clarify':
                clarification = self.agent.use_tool(
                    'request_clarification',
                    case_id=context['case_id'],
                    target=context['target'],
                    question=context['question']
                )
                
                print(f"   ✅ Clarification requested")
                task.complete(clarification)
            
            elif action == 'sanction':
                sanction = self.agent.use_tool(
                    'sanction_agent',
                    target_agent=context['target_agent'],
                    reason=context['reason']
                )
                
                print(f"   ✅ SANCTION ISSUED to {context['target_agent']}")
                print(f"      Reason: {context['reason']}")
                
                task.complete(sanction)
        
        except Exception as e:
            print(f"   ❌ Task failed: {e}")
            task.fail(str(e))
        
        print()
    
    def decision_loop(self):
        """Judicial decision loop"""
        print("🧠 JUDICIAL DECISION LOOP STARTED")
        print()
        
        while self.agent.active:
            try:
                task = self.agent.get_next_task()
                
                if task:
                    # Thorough judges deliberate longer
                    if self.agent.personality['thoroughness'] > 0.8:
                        delay = random.uniform(1.0, 3.0)
                        print(f"⏱️  Judicial deliberation: {delay:.1f}s")
                        time.sleep(delay)
                    
                    self.execute_task(task)
                else:
                    time.sleep(config.AGENT_DECISION_INTERVAL)
            
            except Exception as e:
                print(f"⚠️  Decision loop error: {e}")
                time.sleep(1)
    
    def kafka_listener(self):
        """Listen to all courtroom activity"""
        print("📡 KAFKA COURTROOM LISTENER STARTED")
        print()
        
        for message in self.consumer:
            event = message.value
            topic = message.topic
            
            if topic == config.TOPIC_PROSECUTION:
                print(f"👂 Prosecution argument: {event['case_id']}")
                self.process_prosecution_argument(event)
            
            elif topic == config.TOPIC_DEFENSE:
                print(f"👂 Defense argument: {event['case_id']}")
                self.process_defense_argument(event)
            
            elif topic == config.TOPIC_COURTROOM_EVENTS:
                self.process_courtroom_event(event)
    
    def run(self):
        """Run autonomous judge"""
        print("🚀 AUTONOMOUS JUDGE ACTIVATED")
        print()
        
        decision_thread = threading.Thread(target=self.decision_loop, daemon=True)
        decision_thread.start()
        
        try:
            self.kafka_listener()
        except KeyboardInterrupt:
            print("\n\n⚠️  Judge retiring...")
            self.agent.active = False
        finally:
            self.consumer.close()
            self.producer.close()
            print("✅ Judge retired")
            print(f"\n📊 Final Stats:")
            print(json.dumps(self.agent.get_status(), indent=2))
            print(f"\n👥 Agent Behavior Observed:")
            print(json.dumps(self.agent_behavior, indent=2))


def main():
    print()
    print("╔" + "═" * 68 + "╗")
    print("║" + " " * 18 + "⚖️  AUTONOMOUS JUDGE AGENT" + " " * 24 + "║")
    print("║" + " " * 20 + "(Google ADK Implementation)" + " " * 20 + "║")
    print("╚" + "═" * 68 + "╝")
    print()
    print("🎭 AUTONOMOUS FEATURES:")
    print("   • Manages multiple cases simultaneously")
    print("   • DECIDES when to render verdicts")
    print("   • Can delay indefinitely if unclear")
    print("   • Requests clarifications")
    print("   • Sanctions misbehaving agents")
    print("   • Issues dismissals/provisional verdicts")
    print()
    print("🧠 EMERGENT BEHAVIORS:")
    print("   • Verdict timing varies (not automatic)")
    print("   • May get overwhelmed and delay")
    print("   • Sanctions spam/escalations")
    print("   • Personality affects strictness")
    print("   • Strategic case management")
    print()
    
    agent = AutonomousJudgeAgent()
    agent.run()


if __name__ == "__main__":
    main()
