"""
ADK Tools for Courtroom Agents
================================

Tools that agents use to perform actions in the courtroom.
"""

from adk import Tool, Agent
from kafka import KafkaProducer
import json
from datetime import datetime
from typing import Dict, Any
import config


class AnalyzeCaseTool(Tool):
    """Prosecutor tool: Analyze a case for prosecution"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "analyze_case",
            "Analyze a case and build prosecution argument"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, case: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze case and return prosecution argument"""
        # Agent reasons about the case
        prompt = f"""Analyze this case for prosecution:

Defendant: {case['defendant']}
Charge: {case['charge']}
Evidence: {case['evidence']}

Provide:
1. Severity score (1-10)
2. Key argument points
3. Recommended action"""
        
        reasoning = agent.reason(prompt)
        
        # Parse or use default
        severity = agent.personality['aggressiveness'] * 10
        
        argument = {
            'case_id': case['case_id'],
            'agent': agent.name,
            'type': 'prosecution',
            'severity_score': int(severity),
            'argument': reasoning if reasoning else f"Strong prosecution for {case['charge']}",
            'timestamp': datetime.now().isoformat(),
            'agent_state': {
                'confidence': agent.personality['aggressiveness'],
                'task_load': len(agent.task_queue)
            }
        }
        
        # Remember this case
        agent.memory.remember_short(f"case_{case['case_id']}", case)
        agent.memory.remember_long('prosecuted_cases', case['case_id'])
        
        return argument


class EscalateChargeTool(Tool):
    """Prosecutor tool: Escalate severity of a charge"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "escalate_charge",
            "Escalate the severity of prosecution"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, case_id: str, reason: str) -> Dict[str, Any]:
        """Escalate a case"""
        escalation = {
            'case_id': case_id,
            'agent': agent.name,
            'type': 'escalation',
            'reason': reason,
            'new_severity': 10,  # Max
            'timestamp': datetime.now().isoformat()
        }
        
        # Publish to courtroom events
        self.producer.send(config.TOPIC_COURTROOM_EVENTS, escalation)
        self.producer.flush()
        
        # Increase aggressiveness slightly
        agent.update_personality('aggressiveness', 0.05)
        
        return escalation


class RespondToDefenseTool(Tool):
    """Prosecutor tool: Counter defense arguments"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "respond_to_defense",
            "Respond to defense arguments"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, defense_arg: Dict[str, Any]) -> Dict[str, Any]:
        """Counter a defense argument"""
        prompt = f"""The defense argues:
{defense_arg.get('argument', '')}

Mitigation score: {defense_arg.get('mitigation_score', 5)}

Provide a strong counter-argument."""
        
        counter = agent.reason(prompt)
        
        response = {
            'case_id': defense_arg['case_id'],
            'agent': agent.name,
            'type': 'counter_argument',
            'target': 'defense',
            'argument': counter if counter else "The defense's arguments are weak and irrelevant.",
            'timestamp': datetime.now().isoformat()
        }
        
        # Publish counter-argument
        self.producer.send(config.TOPIC_COURTROOM_EVENTS, response)
        self.producer.flush()
        
        return response


class FindMitigationsTool(Tool):
    """Defense tool: Find mitigating circumstances"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "find_mitigations",
            "Find mitigating circumstances for defense"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, case: Dict[str, Any]) -> Dict[str, Any]:
        """Find mitigations and build defense"""
        prompt = f"""Build a defense for:

Defendant: {case['defendant']}
Charge: {case['charge']}
Evidence: {case['evidence']}

Find:
1. Mitigating factors
2. Context
3. Recommended leniency"""
        
        reasoning = agent.reason(prompt)
        
        # Higher patience = stronger mitigation
        mitigation = agent.personality['patience'] * 10
        
        argument = {
            'case_id': case['case_id'],
            'agent': agent.name,
            'type': 'defense',
            'mitigation_score': int(mitigation),
            'argument': reasoning if reasoning else f"Strong mitigations found for {case['defendant']}",
            'timestamp': datetime.now().isoformat(),
            'agent_state': {
                'empathy': agent.personality['patience'],
                'task_load': len(agent.task_queue)
            }
        }
        
        agent.memory.remember_short(f"case_{case['case_id']}", case)
        agent.memory.remember_long('defended_cases', case['case_id'])
        
        return argument


class CounterArgumentTool(Tool):
    """Defense tool: Counter prosecution arguments"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "counter_argument",
            "Counter prosecution arguments"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, prosecution_arg: Dict[str, Any]) -> Dict[str, Any]:
        """Counter a prosecution argument"""
        prompt = f"""The prosecution argues:
{prosecution_arg.get('argument', '')}

Severity score: {prosecution_arg.get('severity_score', 5)}

Provide a strong defense counter."""
        
        counter = agent.reason(prompt)
        
        response = {
            'case_id': prosecution_arg['case_id'],
            'agent': agent.name,
            'type': 'counter_argument',
            'target': 'prosecution',
            'argument': counter if counter else "The prosecution exaggerates and lacks context.",
            'timestamp': datetime.now().isoformat()
        }
        
        self.producer.send(config.TOPIC_COURTROOM_EVENTS, response)
        self.producer.flush()
        
        return response


class RequestDismissalTool(Tool):
    """Defense tool: Request case dismissal"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "request_dismissal",
            "Request case dismissal"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, case_id: str, reason: str) -> Dict[str, Any]:
        """Request dismissal"""
        request = {
            'case_id': case_id,
            'agent': agent.name,
            'type': 'dismissal_request',
            'reason': reason,
            'timestamp': datetime.now().isoformat()
        }
        
        self.producer.send(config.TOPIC_COURTROOM_EVENTS, request)
        self.producer.flush()
        
        return request


class CorrelateEvidenceTool(Tool):
    """Judge tool: Correlate arguments from both sides"""
    
    def __init__(self):
        super().__init__(
            "correlate_evidence",
            "Correlate prosecution and defense arguments"
        )
    
    def execute(self, agent: Agent, case_id: str) -> Dict[str, Any]:
        """Correlate all arguments for a case"""
        # Retrieve from memory
        prosecution_args = agent.memory.recall(f"prosecution_{case_id}") or []
        defense_args = agent.memory.recall(f"defense_{case_id}") or []
        events = agent.memory.recall(f"events_{case_id}") or []
        
        correlation = {
            'case_id': case_id,
            'prosecution_count': len(prosecution_args) if isinstance(prosecution_args, list) else 1,
            'defense_count': len(defense_args) if isinstance(defense_args, list) else 1,
            'events_count': len(events) if isinstance(events, list) else 0,
            'complexity': len(prosecution_args) + len(defense_args) if isinstance(prosecution_args, list) and isinstance(defense_args, list) else 2
        }
        
        return correlation


class RequestClarificationTool(Tool):
    """Judge tool: Request more information"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "request_clarification",
            "Request clarification from agents"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, case_id: str, target: str, question: str) -> Dict[str, Any]:
        """Request clarification"""
        request = {
            'case_id': case_id,
            'agent': agent.name,
            'type': 'clarification_request',
            'target': target,  # 'prosecution' or 'defense'
            'question': question,
            'timestamp': datetime.now().isoformat()
        }
        
        self.producer.send(config.TOPIC_COURTROOM_EVENTS, request)
        self.producer.flush()
        
        return request


class IssueVerdictTool(Tool):
    """Judge tool: Issue final verdict"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "issue_verdict",
            "Issue final verdict for a case"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, case_id: str, decision: str, reasoning: str, penalty: str, final_score: float) -> Dict[str, Any]:
        """Issue verdict"""
        verdict = {
            'case_id': case_id,
            'agent': agent.name,
            'type': 'verdict',
            'decision': decision,
            'reasoning': reasoning,
            'penalty': penalty,
            'final_score': final_score,
            'timestamp': datetime.now().isoformat(),
            'deliberation_time': agent.memory.recall(f"started_{case_id}_time")
        }
        
        self.producer.send(config.TOPIC_VERDICTS, verdict)
        self.producer.flush()
        
        # Clear case from memory
        agent.memory.short_term.pop(f"prosecution_{case_id}", None)
        agent.memory.short_term.pop(f"defense_{case_id}", None)
        agent.memory.short_term.pop(f"events_{case_id}", None)
        
        # Learn from verdict
        agent.memory.remember_long('verdicts_issued', {
            'case_id': case_id,
            'decision': decision,
            'score': final_score
        })
        
        return verdict


class SanctionAgentTool(Tool):
    """Judge tool: Sanction misbehaving agents"""
    
    def __init__(self, producer: KafkaProducer):
        super().__init__(
            "sanction_agent",
            "Sanction an agent for courtroom misconduct"
        )
        self.producer = producer
    
    def execute(self, agent: Agent, target_agent: str, reason: str) -> Dict[str, Any]:
        """Sanction an agent"""
        sanction = {
            'judge': agent.name,
            'target': target_agent,
            'type': 'sanction',
            'reason': reason,
            'timestamp': datetime.now().isoformat()
        }
        
        self.producer.send(config.TOPIC_COURTROOM_EVENTS, sanction)
        self.producer.flush()
        
        # Judge becomes less patient with sanctioned agent
        agent.update_personality('patience', -0.02)
        
        return sanction
