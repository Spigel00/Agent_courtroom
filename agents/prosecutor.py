"""
Prosecutor Agent - Google ADK Implementation
=============================================

This agent autonomously processes cases using Google's Agent Development Kit.

GOOGLE ADK FEATURES:
===================
1. AGENT FRAMEWORK
   - Structured agent with defined role and capabilities
   - Built-in state management
   - Tool integration capabilities

2. LOCAL LLM INTEGRATION
   - Works with Ollama, LM Studio, or any OpenAI-compatible endpoint
   - No API keys required for local models
   - Fallback to rule-based processing

3. KAFKA INTEGRATION
   - Asynchronous message processing
   - Automatic offset tracking
   - Consumer group management

ARCHITECTURE:
============
Input:  'cases' topic (reads)
Output: 'prosecution_arguments' topic (writes)
State:  Tracked by Kafka (offsets) + Agent state management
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
OUTPUT_TOPIC = config.TOPIC_PROSECUTION
CONSUMER_GROUP = config.CONSUMER_GROUP_PROSECUTOR


class ProsecutorAgent:
    """
    Prosecutor Agent using Google ADK framework
    
    AGENT CHARACTERISTICS:
    - Role: Legal prosecutor
    - Goal: Analyze cases and build strong prosecution arguments
    - Tools: LLM-based reasoning, severity assessment
    - State: Tracks processed cases via Kafka offsets
    """
    
    def __init__(self):
        """
        Initialize prosecutor agent with Google ADK integration
        
        AGENT SETUP:
        - LLM client for reasoning
        - Kafka consumer for case intake
        - Kafka producer for argument output
        - Role-based system prompts
        """
        
        print("⚖️  PROSECUTOR AGENT (Google ADK) STARTING...")
        print("=" * 60)
        
        # Initialize LLM client (supports local models)
        self.llm = get_llm_client()
        self.use_llm = self.llm.is_available()
        
        # Agent configuration
        self.agent_role = "prosecutor"
        self.agent_capabilities = [
            "case_analysis",
            "severity_assessment",
            "legal_argumentation"
        ]
        
        # Kafka Consumer: Reads from 'cases' topic
        print(f"🔌 Connecting as consumer group: '{CONSUMER_GROUP}'")
        self.consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=[BROKER],
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Kafka Producer: Writes to 'prosecution_arguments' topic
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
        Agent action: Analyze case using available reasoning methods
        
        GOOGLE ADK PATTERN:
        - Agent uses tools/capabilities to accomplish task
        - Tries sophisticated methods first (LLM)
        - Falls back to simpler methods if needed
        - Returns structured result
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
        - More nuanced, context-aware arguments
        
        RULE-BASED FALLBACK:
        - Simple keyword matching
        - Reliable but less sophisticated
        """
        
        # Try LLM first
        if self.use_llm:
            result = self._analyze_with_llm(case)
            if result:
                return result
            # If LLM fails, fall through to rule-based
            print("   ⚠️  LLM failed, using rule-based fallback")
        
        # Rule-based fallback
        return self._analyze_rule_based(case)
    
    def _analyze_with_llm(self, case):
        """Use LLM to analyze case"""
        try:
            prompt = prompts.build_prosecutor_prompt(case)
            response = self.llm.generate(
                prompt,
                system_prompt=prompts.PROSECUTOR_SYSTEM_PROMPT
            )
            
            if not response:
                return None
            
            # Parse LLM response
            severity_score, argument, recommendation = prompts.parse_prosecutor_response(response)
            
            # If argument is empty, use the whole response
            if not argument:
                argument = response
            
            return {
                'case_id': case['case_id'],
                'agent': 'prosecutor',
                'severity_score': severity_score,
                'argument': argument,
                'recommendation': recommendation,
                'mode': 'llm',
                'timestamp': datetime.now().isoformat()
            }
        except Exception as e:
            print(f"   ⚠️  LLM error: {e}")
            return None
    
    def _analyze_rule_based(self, case):
        """Rule-based analysis (fallback)"""
        charge = case['charge'].lower()
        evidence = case['evidence'].lower()
        
        # Simple keyword-based severity scoring
        severity_score = 5  # Base severity
        
        # Increase severity based on keywords
        high_risk_words = ['production', 'database', 'outage', 'critical']
        for word in high_risk_words:
            if word in charge or word in evidence:
                severity_score += 2
        
        medium_risk_words = ['deployed', 'bypassed', 'unauthorized']
        for word in medium_risk_words:
            if word in charge or word in evidence:
                severity_score += 1
        
        # Cap at 10
        severity_score = min(severity_score, 10)
        
        # Generate argument based on severity
        if severity_score >= 8:
            tone = "This is a SEVERE violation"
            recommendation = "immediate disciplinary action"
        elif severity_score >= 6:
            tone = "This is a SERIOUS matter"
            recommendation = "formal warning and training"
        else:
            tone = "This incident is concerning"
            recommendation = "a written warning"
        
        argument = (
            f"{tone}. The defendant, {case['defendant']}, "
            f"has been charged with: {case['charge']}. "
            f"Evidence clearly shows: {case['evidence']}. "
            f"The prosecution recommends {recommendation}."
        )
        
        return {
            'case_id': case['case_id'],
            'agent': 'prosecutor',
            'severity_score': severity_score,
            'argument': argument,
            'recommendation': recommendation,
            'mode': 'rule-based',
            'timestamp': datetime.now().isoformat()
        }
    
    def process_case(self, case):
        """Process a single case: analyze + publish argument"""
        
        print(f"⚖️  PROCESSING CASE: {case['case_id']}")
        print(f"   Defendant: {case['defendant']}")
        print(f"   Charge: {case['charge']}")
        
        # Analyze the case
        argument = self.analyze_case(case)
        
        # Show which mode was used
        mode_icon = "🤖" if argument.get('mode') == 'llm' else "📐"
        print(f"   {mode_icon} Mode: {argument.get('mode', 'rule-based').upper()}")
        print(f"   📊 Severity Score: {argument['severity_score']}/10")
        print(f"   📝 Argument: {argument['argument'][:80]}...")
        
        # Publish to prosecution_arguments topic
        self.producer.send(OUTPUT_TOPIC, argument)
        self.producer.flush()
        
        print(f"   ✅ Published to '{OUTPUT_TOPIC}'")
        print()
    
    def run(self):
        """
        Main loop: continuously consume cases and process them
        
        KEY INSIGHT:
        This runs FOREVER (until you stop it with Ctrl+C).
        It waits for new cases to arrive in Kafka!
        """
        
        print("🎯 WAITING FOR CASES...")
        print("💡 TIP: Run the case producer in another terminal!")
        print("   Ctrl+C to stop\n")
        
        try:
            for message in self.consumer:
                case = message.value
                
                # Show offset info (educational)
                print(f"📍 Offset: {message.offset} | Partition: {message.partition}")
                
                self.process_case(case)
                
        except KeyboardInterrupt:
            print("\n\n⚠️  Prosecutor agent shutting down...")
        finally:
            self.consumer.close()
            self.producer.close()
            print("✅ Closed connections")


def main():
    print()
    print("╔" + "═" * 58 + "╗")
    print("║" + " " * 15 + "🏛️  PROSECUTOR AGENT" + " " * 22 + "║")
    print("╚" + "═" * 58 + "╝")
    print()
    print("📚 WHAT THIS AGENT DOES:")
    print("   • Consumes cases from Kafka")
    print("   • Analyzes evidence (rule-based)")
    print("   • Assigns severity score")
    print("   • Publishes prosecution argument")
    print()
    print("🔑 WHY KAFKA?")
    print("   • Can restart without losing progress (offset tracking)")
    print("   • Doesn't need to know about other agents")
    print("   • Processes cases asynchronously")
    print("   • Can scale horizontally (run multiple instances)")
    print()
    
    agent = ProsecutorAgent()
    agent.run()


if __name__ == "__main__":
    main()
