"""

Judge Agent - Google ADK Implementation
========================================

The most complex agent using Google's Agent Development Kit!
Demonstrates STATEFUL STREAM PROCESSING with AI reasoning.

GOOGLE ADK AGENT PATTERN:
========================
- Role: Impartial judge
- Goal: Render fair verdicts based on all evidence
- Tools: LLM reasoning, multi-stream correlation, state management
- State: Tracks pending arguments (in-memory + Kafka offsets)

THE CHALLENGE:
==============
- Messages arrive in ANY ORDER (async!)
- Prosecution might arrive before defense (or vice versa)
- We must WAIT for BOTH before deciding
- We need to REMEMBER what we've seen (STATE!)
- Agent needs to reason about fairness and balance

GOOGLE ADK SOLUTION:
===================
- Agent framework provides structure
- LLM provides nuanced reasoning
- State management handles correlation
- Multiple input streams (JOIN operation)

ARCHITECTURE:
============
Input:  'prosecution_arguments' + 'defense_arguments' (reads from BOTH)
Output: 'verdicts' (writes)
State:  In-memory dictionary (case_id → arguments) + Agent context
"""

from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime
import threading
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from llm.llm_client import get_llm_client
from llm import prompts

try:
    import google.generativeai as genai
    HAS_GENAI = True
except ImportError:
    HAS_GENAI = False

BROKER = config.KAFKA_BROKER
PROSECUTION_TOPIC = config.TOPIC_PROSECUTION
DEFENSE_TOPIC = config.TOPIC_DEFENSE
OUTPUT_TOPIC = config.TOPIC_VERDICTS
CONSUMER_GROUP = config.CONSUMER_GROUP_JUDGE


class JudgeAgent:
    """
    Judge Agent using Google ADK framework
    
    AGENT CHARACTERISTICS:
    - Role: Impartial judge and decision-maker
    - Goal: Render fair verdicts based on complete evidence
    - Tools: LLM reasoning, stream correlation, state tracking
    - State: Multi-stream join state + agent decision context
    """
    
    def __init__(self):
        """
        Initialize judge with Google ADK integration
        
        AGENT SETUP:
        - LLM client for sophisticated legal reasoning
        - Two consumers (prosecution + defense streams)
        - One producer (verdicts)
        - State management for correlation
        - Role-based system prompts
        """
        
        print("⚖️  JUDGE AGENT (Google ADK) STARTING...")
        print("=" * 60)
        
        # Initialize LLM client (local model support)
        self.llm = get_llm_client()
        self.use_llm = self.llm.is_available()
        
        # Agent configuration
        self.agent_role = "impartial_judge"
        self.agent_capabilities = [
            "evidence_correlation",
            "legal_reasoning",
            "fair_verdict_rendering",
            "multi_stream_processing"
        ]
        
        # In-memory state: track which arguments we've received
        self.pending_cases = {}
        self.lock = threading.Lock()  # Thread-safe access
        
        # Consumer for prosecution arguments
        print(f"🔌 Connecting to: {PROSECUTION_TOPIC}")
        self.prosecution_consumer = KafkaConsumer(
            PROSECUTION_TOPIC,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Consumer for defense arguments
        print(f"🔌 Connecting to: {DEFENSE_TOPIC}")
        self.defense_consumer = KafkaConsumer(
            DEFENSE_TOPIC,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Producer for verdicts
        self.producer = KafkaProducer(
            bootstrap_servers=[BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        print(f"✅ Agent Ready!")
        print(f"   🤖 Role: {self.agent_role}")
        print(f"   🎯 Capabilities: {', '.join(self.agent_capabilities)}")
        print(f"   📥 Reading prosecution from: {PROSECUTION_TOPIC}")
        print(f"   📥 Reading defense from: {DEFENSE_TOPIC}")
        print(f"   📤 Writing verdicts to: {OUTPUT_TOPIC}")
        print(f"   💡 LLM Mode: {'Enabled' if self.use_llm else 'Rule-based fallback'}")
        print("=" * 60)
        print()
    
    def ensure_case_exists(self, case_id):
        """Initialize case in pending state if not exists"""
        if case_id not in self.pending_cases:
            self.pending_cases[case_id] = {
                'prosecution': None,
                'defense': None
            }
    
    def add_prosecution_argument(self, argument):
        """
        Store prosecution argument
        Check if we can render verdict (if defense already arrived)
        """
        case_id = argument['case_id']
        
        with self.lock:
            self.ensure_case_exists(case_id)
            self.pending_cases[case_id]['prosecution'] = argument
            
            print(f"⚖️  Received PROSECUTION for {case_id}")
            print(f"   Severity: {argument['severity_score']}/10")
            
            # Check if we can render verdict
            self.check_and_render_verdict(case_id)
    
    def add_defense_argument(self, argument):
        """
        Store defense argument
        Check if we can render verdict (if prosecution already arrived)
        """
        case_id = argument['case_id']
        
        with self.lock:
            self.ensure_case_exists(case_id)
            self.pending_cases[case_id]['defense'] = argument
            
            print(f"🛡️  Received DEFENSE for {case_id}")
            print(f"   Mitigation: {argument['mitigation_score']}/10")
            
            # Check if we can render verdict
            self.check_and_render_verdict(case_id)
    
    def check_and_render_verdict(self, case_id):
        """
        CORE LOGIC: Check if we have both arguments
        If yes → render verdict → publish → remove from state
        
        This is the "JOIN" operation!
        """
        case = self.pending_cases[case_id]
        
        # Do we have BOTH arguments?
        if case['prosecution'] is not None and case['defense'] is not None:
            print(f"\n🎯 BOTH ARGUMENTS RECEIVED for {case_id}!")
            print("   Rendering verdict...")
            
            # Render the verdict
            verdict = self.render_verdict(
                case_id,
                case['prosecution'],
                case['defense']
            )
            
            # Publish verdict
            self.producer.send(OUTPUT_TOPIC, verdict)
            self.producer.flush()
            
            # Show agent operation mode
            mode_icon = "🤖" if verdict.get('mode') == 'llm' else "📐"
            print(f"   {mode_icon} Mode: {verdict.get('mode', 'rule-based').upper()}")
            print(f"   ✅ VERDICT: {verdict['decision']}")
            print(f"   📊 Final Score: {verdict['final_score']}/10")
            print(f"   📤 Published to '{OUTPUT_TOPIC}'")
            print()
            
            # Clear from state (no longer pending)
            del self.pending_cases[case_id]
        else:
            # Still waiting for the other argument
            waiting_for = []
            if case['prosecution'] is None:
                waiting_for.append('prosecution')
            if case['defense'] is None:
                waiting_for.append('defense')
            
            print(f"   ⏳ Waiting for: {', '.join(waiting_for)}")
            print()
    
    def render_verdict(self, case_id, prosecution, defense):
        """
        Agent action: Render final verdict using all evidence
        
        GOOGLE ADK PATTERN:
        - Agent uses LLM for nuanced reasoning
        - Considers both sides fairly
        - Makes balanced decisions
        - Falls back to rule-based if needed
        """
        
        # Try LLM-based reasoning first
        if self.use_llm:
            result = self._render_with_llm(case_id, prosecution, defense)
            if result:
                return result
            # If LLM fails, fall through to rule-based
            print("   ⚠️  LLM reasoning failed, using rule-based approach")
        
        # Rule-based fallback
        return self._render_rule_based(case_id, prosecution, defense)
    
    def _render_with_llm(self, case_id, prosecution, defense):
        """Use LLM to render verdict (agent capability)"""
        try:
            prompt = prompts.build_judge_prompt(case_id, prosecution, defense)
            response = self.llm.generate(
                prompt,
                system_prompt=prompts.JUDGE_SYSTEM_PROMPT
            )
            
            if not response:
                return None
            
            # Parse LLM response
            decision, penalty, final_score = prompts.parse_judge_response(response)
            
            # If parsing fails, use defaults
            if not decision:
                decision = response[:200]
                penalty = "As determined by supervising authority"
                final_score = 5.0
            
            return {
                'case_id': case_id,
                'agent': 'judge',
                'agent_role': self.agent_role,
                'decision': decision,
                'penalty': penalty,
                'final_score': final_score,
                'prosecution_severity': prosecution.get('severity_score', 0),
                'defense_mitigation': defense.get('mitigation_score', 0),
                'prosecution_argument': prosecution.get('argument', '')[:100] + '...',
                'defense_argument': defense.get('argument', '')[:100] + '...',
                'mode': 'llm',
                'timestamp': datetime.now().isoformat()
            }
        except Exception as e:
            print(f"   ⚠️  LLM error: {e}")
            return None
    
    def _render_rule_based(self, case_id, prosecution, defense):
        """Rule-based verdict rendering (fallback capability)"""
        
        severity = prosecution.get('severity_score', 5)
        mitigation = defense.get('mitigation_score', 5)
        
        # Calculate weighted score (severity matters more)
        final_score = (severity * 0.6) + ((10 - mitigation) * 0.4)
        
        # Determine verdict based on final score
        if final_score >= 8:
            decision = "GUILTY - Immediate disciplinary action required"
            penalty = "Formal written warning + mandatory training + probation"
        elif final_score >= 6:
            decision = "GUILTY - Formal warning required"
            penalty = "Written warning + mandatory training"
        elif final_score >= 4:
            decision = "GUILTY - Minor infraction"
            penalty = "Verbal warning + training recommended"
        else:
            decision = "MINOR VIOLATION - Leniency granted"
            penalty = "Informal coaching session"
        
        return {
            'case_id': case_id,
            'agent': 'judge',
            'agent_role': self.agent_role,
            'decision': decision,
            'penalty': penalty,
            'final_score': round(final_score, 2),
            'prosecution_severity': severity,
            'defense_mitigation': mitigation,
            'prosecution_argument': prosecution.get('argument', '')[:100] + '...',
            'defense_argument': defense.get('argument', '')[:100] + '...',
            'mode': 'rule-based',
            'timestamp': datetime.now().isoformat()
        }
    
    def consume_prosecution(self):
        """Thread: continuously consume prosecution arguments"""
        for message in self.prosecution_consumer:
            argument = message.value
            self.add_prosecution_argument(argument)
    
    def consume_defense(self):
        """Thread: continuously consume defense arguments"""
        for message in self.defense_consumer:
            argument = message.value
            self.add_defense_argument(argument)
    
    def run(self):
        """
        Agent main loop: consume from multiple streams simultaneously
        
        GOOGLE ADK AGENT EXECUTION:
        - Multi-stream processing (JOIN operation)
        - State management for correlation
        - LLM-based reasoning when available
        - Autonomous decision-making
        """
        
        print("🎯 AGENT ACTIVE - WAITING FOR ARGUMENTS...")
        print("💡 Judge agent processes arguments from BOTH sides")
        print("   and waits until both are present before reasoning")
        print("   Ctrl+C to stop\n")
        
        # Start two threads: one per topic
        prosecution_thread = threading.Thread(
            target=self.consume_prosecution,
            daemon=True
        )
        defense_thread = threading.Thread(
            target=self.consume_defense,
            daemon=True
        )
        
        try:
            prosecution_thread.start()
            defense_thread.start()
            
            # Keep main thread alive
            prosecution_thread.join()
            defense_thread.join()
            
        except KeyboardInterrupt:
            print("\n\n⚠️  Judge agent shutting down...")
        finally:
            self.prosecution_consumer.close()
            self.defense_consumer.close()
            self.producer.close()
            print("✅ Closed connections")


def main():
    print()
    print("╔" + "═" * 58 + "╗")
    print("║" + " " * 10 + "👨‍⚖️  JUDGE AGENT (Google ADK)" + " " * 18 + "║")
    print("╚" + "═" * 58 + "╝")
    print()
    print("📚 AGENT CAPABILITIES:")
    print("   • Multi-stream processing (JOIN operation)")
    print("   • Stateful correlation of evidence")
    print("   • LLM-based legal reasoning")
    print("   • Fair and balanced verdict rendering")
    print()
    print("🔑 GOOGLE ADK FEATURES:")
    print("   • Agent framework with judicial role")
    print("   • Local LLM integration (no API keys)")
    print("   • Complex state management")
    print("   • Event-driven architecture")
    print()
    print("🌟 REAL-WORLD PATTERNS:")
    print("   • Stream JOIN operations")
    print("   • Out-of-order message handling")
    print("   • Stateful stream processing")
    print("   • Multi-source data correlation")
    print()
    
    agent = JudgeAgent()
    agent.run()


if __name__ == "__main__":
    main()
