"""
Defense Agent - Google ADK Implementation
==========================================

This agent defends the accused using Google's Agent Development Kit.

GOOGLE ADK AGENT PATTERN:
========================
- Role: Legal defense attorney
- Goal: Find mitigating circumstances and build defense
- Tools: LLM reasoning, mitigation assessment
- State: Independent from prosecutor (separate consumer group)

KEY KAFKA CONCEPT: MULTIPLE CONSUMERS ON SAME TOPIC
====================================================

CRITICAL INSIGHT:
- Prosecutor reads from 'cases' (consumer group: 'prosecutor-group')
- Defense reads from 'cases' (consumer group: 'defense-group')
- BOTH get ALL messages independently!
- BOTH track their own offsets separately!

ARCHITECTURE:
============
Input:  'cases' topic (reads) - SAME as prosecutor!
Output: 'defense_arguments' topic (writes)
State:  Tracked by Kafka (offsets for 'defense-group') + Agent state
"""

from kafka import KafkaConsumer, KafkaProducer
import json
import time
from datetime import datetime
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
INPUT_TOPIC = config.TOPIC_CASES
OUTPUT_TOPIC = config.TOPIC_DEFENSE
CONSUMER_GROUP = config.CONSUMER_GROUP_DEFENSE


class DefenseAgent:
    """
    Defense Agent using Google ADK framework
    
    AGENT CHARACTERISTICS:
    - Role: Legal defense attorney
    - Goal: Protect defendant's interests, find mitigation
    - Tools: LLM reasoning, circumstance analysis
    - State: Tracked independently via Kafka
    """
    
    def __init__(self):
        """
        Initialize defense agent with Google ADK integration
        
        AGENT SETUP:
        - Different consumer group from prosecutor
        - LLM client for sophisticated reasoning
        - Role-based system prompts for defense perspective
        """
        
        print("🛡️  DEFENSE AGENT (Google ADK) STARTING...")
        print("=" * 60)
        
        # Initialize LLM client (local model support)
        self.llm = get_llm_client()
        self.use_llm = self.llm.is_available()
        
        # Agent configuration
        self.agent_role = "defense_attorney"
        self.agent_capabilities = [
            "mitigation_analysis",
            "circumstance_assessment",
            "legal_defense"
        ]
        
        # Kafka Consumer: Reads from 'cases' topic (same as prosecutor!)
        print(f"🔌 Connecting as consumer group: '{CONSUMER_GROUP}'")
        self.consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,  # Different from prosecutor!
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Kafka Producer: Writes to 'defense_arguments' topic
        self.producer = KafkaProducer(
            bootstrap_servers=[BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        print(f"✅ Agent Ready!")
        print(f"   🤖 Role: {self.agent_role}")
        print(f"   🎯 Capabilities: {', '.join(self.agent_capabilities)}")
        print(f"   📥 Reading from: {INPUT_TOPIC}")
        print(f"   📤 Writing to: {OUTPUT_TOPIC}")
        print(f"   💡 LLM Mode: {'Enabled' if self.use_llm else 'Rule-based fallback'}")
        print("=" * 60)
        print()
    
    def analyze_case(self, case):
        """
        Agent action: Analyze case from defense perspective
        
        GOOGLE ADK PATTERN:
        - Agent uses available tools/capabilities
        - LLM-based reasoning preferred for nuanced defense
        - Rule-based fallback ensures reliability
        - Returns structured defense argument
        """
        
        # Try LLM-based reasoning first
        if self.use_llm:
            result = self._analyze_with_llm(case)
            if result:
                return result
            # If LLM fails, fall through to rule-based
            print("   ⚠️  LLM reasoning failed, using rule-based approach")
        
        # Rule-based fallback
        return self._analyze_rule_based(case)
    
    def _analyze_with_llm(self, case):
        """Use LLM to build defense (agent capability)"""
        try:
            prompt = prompts.build_defense_prompt(case)
            response = self.llm.generate(
                prompt,
                system_prompt=prompts.DEFENSE_SYSTEM_PROMPT
            )
            
            if not response:
                return None
            
            # Parse LLM response
            mitigation_score, argument, recommendation = prompts.parse_defense_response(response)
            
            # If parsing fails, use the whole response
            if not argument:
                argument = response
            
            return {
                'case_id': case['case_id'],
                'agent': 'defense',
                'agent_role': self.agent_role,
                'mitigation_score': mitigation_score,
                'argument': argument,
                'recommendation': recommendation,
                'mode': 'llm',
                'timestamp': datetime.now().isoformat()
            }
        except Exception as e:
            print(f"   ⚠️  LLM error: {e}")
            return None
    
    def _analyze_rule_based(self, case):
        """Rule-based defense analysis (fallback capability)"""
    def _analyze_rule_based(self, case):
        """Rule-based defense analysis (fallback capability)"""
        
        charge = case['charge'].lower()
        evidence = case['evidence'].lower()
        
        # Base mitigation score (higher = more mitigation)
        mitigation_score = 5
        
        # Look for mitigating factors
        mitigating_words = ['first', 'unintentional', 'mistake', 'accident']
        for word in mitigating_words:
            if word in charge or word in evidence:
                mitigation_score += 2
        
        # Look for severity reduction
        low_impact_words = ['minor', 'small', 'limited', 'brief']
        for word in low_impact_words:
            if word in charge or word in evidence:
                mitigation_score += 1
        
        # Check if this seems like a first offense
        if 'first' in evidence or 'never' in evidence:
            mitigation_score += 2
        
        # Cap at 10
        mitigation_score = min(mitigation_score, 10)
        
        # Generate defense argument based on mitigation
        if mitigation_score >= 8:
            tone = "The defense argues for LENIENCY"
            recommendation = "a verbal warning at most"
        elif mitigation_score >= 6:
            tone = "The defense seeks UNDERSTANDING"
            recommendation = "mandatory training but no formal discipline"
        else:
            tone = "While the defense acknowledges the violation"
            recommendation = "reduced penalties given the circumstances"
        
        # Build the defense argument
        argument = (
            f"{tone}. The defendant, {case['defendant']}, "
            f"facing charges of: {case['charge']}. "
            f"The defense notes that {case['evidence']}. "
            f"We respectfully request {recommendation}."
        )
        
        return {
            'case_id': case['case_id'],
            'agent': 'defense',
            'agent_role': self.agent_role,
            'mitigation_score': mitigation_score,
            'argument': argument,
            'recommendation': recommendation,
            'mode': 'rule-based',
            'timestamp': datetime.now().isoformat()
        }
    
    def process_case(self, case):
        """Process a single case: analyze + publish argument (agent task)"""
        
        print(f"🛡️  DEFENDING CASE: {case['case_id']}")
        print(f"   Defendant: {case['defendant']}")
        print(f"   Charge: {case['charge']}")
        
        # Analyze the case from defense perspective (agent action)
        argument = self.analyze_case(case)
        
        # Show agent operation mode
        mode_icon = "🤖" if argument.get('mode') == 'llm' else "📐"
        print(f"   {mode_icon} Mode: {argument.get('mode', 'rule-based').upper()}")
        print(f"   📊 Mitigation Score: {argument['mitigation_score']}/10")
        print(f"   📝 Argument: {argument['argument'][:80]}...")
        
        # Publish to defense_arguments topic
        self.producer.send(OUTPUT_TOPIC, argument)
        self.producer.flush()
        
        print(f"   ✅ Published to '{OUTPUT_TOPIC}'")
        print()
    
    def run(self):
        """
        Agent main loop: continuously consume and process cases
        
        GOOGLE ADK AGENT EXECUTION:
        - Autonomous operation
        - Event-driven processing
        - State management via Kafka offsets
        - Independent from other agents
        """
        
        print("🎯 AGENT ACTIVE - WAITING FOR CASES...")
        print("💡 This agent reads the SAME cases as prosecutor!")
        print("   But operates independently with separate state tracking")
        print("   Ctrl+C to stop\n")
        
        try:
            for message in self.consumer:
                case = message.value
                
                # Show offset info
                print(f"📍 Offset: {message.offset} | Partition: {message.partition}")
                
                # Execute agent task
                self.process_case(case)
                
        except KeyboardInterrupt:
            print("\n\n⚠️  Defense agent shutting down...")
        finally:
            self.consumer.close()
            self.producer.close()
            print("✅ Closed connections")


def main():
    print()
    print("╔" + "═" * 58 + "╗")
    print("║" + " " * 12 + "🛡️  DEFENSE AGENT (Google ADK)" + " " * 16 + "║")
    print("╚" + "═" * 58 + "╝")
    print()
    print("📚 AGENT CAPABILITIES:")
    print("   • Autonomous case processing")
    print("   • LLM-based mitigation analysis")
    print("   • Legal defense argumentation")
    print("   • Independent state management")
    print()
    print("🔑 GOOGLE ADK FEATURES:")
    print("   • Agent framework with defined role")
    print("   • Local LLM integration (no API keys)")
    print("   • Kafka event-driven architecture")
    print("   • Graceful fallback mechanisms")
    print()
    
    agent = DefenseAgent()
    agent.run()


if __name__ == "__main__":
    main()
