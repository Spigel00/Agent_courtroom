"""
Google Agent Development Kit - Core Agent Architecture
=======================================================

True ADK Agent implementation with:
- Tool orchestration
- Memory management
- Decision-making loops
- Task execution
- State persistence
"""

from typing import List, Dict, Any, Optional, Callable
from dataclasses import dataclass, field
from datetime import datetime
from abc import ABC, abstractmethod
import json
import threading
import time
import random


@dataclass
class AgentMemory:
    """Agent memory system - short-term, long-term, and behavioral"""
    
    # Short-term memory (current session)
    short_term: Dict[str, Any] = field(default_factory=dict)
    
    # Long-term memory (persistent across sessions)
    long_term: Dict[str, Any] = field(default_factory=dict)
    
    # Behavioral memory (learning from interactions)
    behavioral: Dict[str, Any] = field(default_factory=dict)
    
    def remember_short(self, key: str, value: Any):
        """Store in short-term memory"""
        self.short_term[key] = {
            'value': value,
            'timestamp': datetime.now().isoformat()
        }
    
    def remember_long(self, key: str, value: Any):
        """Store in long-term memory"""
        if key not in self.long_term:
            self.long_term[key] = []
        self.long_term[key].append({
            'value': value,
            'timestamp': datetime.now().isoformat()
        })
    
    def learn_behavior(self, behavior: str, outcome: str, score: float):
        """Learn from behavioral patterns"""
        if behavior not in self.behavioral:
            self.behavioral[behavior] = {
                'attempts': 0,
                'successes': 0,
                'average_score': 0.0
            }
        
        b = self.behavioral[behavior]
        b['attempts'] += 1
        if outcome == 'success':
            b['successes'] += 1
        
        # Update average score
        b['average_score'] = (
            (b['average_score'] * (b['attempts'] - 1) + score) / b['attempts']
        )
    
    def recall(self, key: str, memory_type: str = 'short_term') -> Any:
        """Recall from memory"""
        if memory_type == 'short_term':
            return self.short_term.get(key, {}).get('value')
        elif memory_type == 'long_term':
            return self.long_term.get(key, [])
        elif memory_type == 'behavioral':
            return self.behavioral.get(key, {})
        return None


class Tool(ABC):
    """ADK Tool - Agents use tools to perform actions"""
    
    def __init__(self, name: str, description: str):
        self.name = name
        self.description = description
    
    @abstractmethod
    def execute(self, agent: 'Agent', **kwargs) -> Any:
        """Execute the tool"""
        pass
    
    def __repr__(self):
        return f"Tool({self.name})"


@dataclass
class Task:
    """ADK Task - Unit of work for an agent"""
    
    task_id: str
    description: str
    priority: int = 5  # 1-10, higher = more urgent
    context: Dict[str, Any] = field(default_factory=dict)
    status: str = 'pending'  # pending, in_progress, completed, failed
    result: Any = None
    created_at: datetime = field(default_factory=datetime.now)
    completed_at: Optional[datetime] = None
    
    def complete(self, result: Any):
        """Mark task as completed"""
        self.status = 'completed'
        self.result = result
        self.completed_at = datetime.now()
    
    def fail(self, error: str):
        """Mark task as failed"""
        self.status = 'failed'
        self.result = {'error': error}
        self.completed_at = datetime.now()


class Agent:
    """
    Google ADK Agent - Autonomous intelligent agent
    
    Features:
    - Tool orchestration
    - Memory management
    - Task queue
    - Decision-making
    - Personality traits
    """
    
    def __init__(
        self,
        name: str,
        role: str,
        llm_client,
        system_prompt: str,
        tools: List[Tool] = None,
        personality: Dict[str, float] = None
    ):
        self.name = name
        self.role = role
        self.llm = llm_client
        self.system_prompt = system_prompt
        self.tools = {tool.name: tool for tool in (tools or [])}
        
        # Personality traits (0.0 - 1.0)
        self.personality = personality or {
            'aggressiveness': 0.5,
            'patience': 0.5,
            'thoroughness': 0.5,
            'adaptability': 0.5
        }
        
        # Memory system
        self.memory = AgentMemory()
        
        # Task queue (priority-based)
        self.task_queue: List[Task] = []
        self.task_lock = threading.Lock()
        
        # Agent state
        self.active = True
        self.stats = {
            'tasks_completed': 0,
            'tasks_failed': 0,
            'decisions_made': 0,
            'tools_used': 0
        }
    
    def add_tool(self, tool: Tool):
        """Add a tool to the agent's toolkit"""
        self.tools[tool.name] = tool
    
    def add_task(self, task: Task):
        """Add task to queue (sorted by priority)"""
        with self.task_lock:
            self.task_queue.append(task)
            self.task_queue.sort(key=lambda t: t.priority, reverse=True)
    
    def get_next_task(self) -> Optional[Task]:
        """Get next task from queue"""
        with self.task_lock:
            if self.task_queue:
                return self.task_queue.pop(0)
        return None
    
    def decide(self, situation: str, options: List[str]) -> str:
        """
        Make a decision using LLM + personality
        
        This is the core of agent autonomy!
        """
        self.stats['decisions_made'] += 1
        
        # Build decision prompt
        prompt = f"""Situation: {situation}

Available options:
{chr(10).join(f"{i+1}. {opt}" for i, opt in enumerate(options))}

Your personality:
- Aggressiveness: {self.personality['aggressiveness']:.2f}
- Patience: {self.personality['patience']:.2f}
- Thoroughness: {self.personality['thoroughness']:.2f}
- Adaptability: {self.personality['adaptability']:.2f}

What do you decide? Respond with the option number or custom action."""
        
        # Use LLM if available
        if self.llm.is_available():
            response = self.llm.generate(prompt, system_prompt=self.system_prompt)
            if response:
                # Parse response for option number
                for i, opt in enumerate(options):
                    if str(i+1) in response[:10] or opt.lower() in response.lower():
                        return opt
                # Return first option if can't parse
                return options[0] if options else "wait"
        
        # Fallback: personality-driven decision
        return self._personality_based_decision(options)
    
    def _personality_based_decision(self, options: List[str]) -> str:
        """Make decision based on personality traits"""
        if not options:
            return "wait"
        
        # Aggressive agents choose first/aggressive options
        if self.personality['aggressiveness'] > 0.7:
            return options[0]
        
        # Patient agents wait more often
        if self.personality['patience'] > 0.7 and 'wait' in str(options).lower():
            return next((o for o in options if 'wait' in o.lower()), options[-1])
        
        # Adaptive agents randomize
        if self.personality['adaptability'] > 0.7:
            return random.choice(options)
        
        # Default: middle option
        return options[len(options) // 2]
    
    def use_tool(self, tool_name: str, **kwargs) -> Any:
        """Execute a tool"""
        if tool_name not in self.tools:
            raise ValueError(f"Tool '{tool_name}' not found")
        
        self.stats['tools_used'] += 1
        tool = self.tools[tool_name]
        
        try:
            result = tool.execute(self, **kwargs)
            self.memory.learn_behavior(
                f"use_tool_{tool_name}",
                'success',
                1.0
            )
            return result
        except Exception as e:
            self.memory.learn_behavior(
                f"use_tool_{tool_name}",
                'failure',
                0.0
            )
            raise e
    
    def reason(self, context: str) -> str:
        """Use LLM to reason about a situation"""
        if self.llm.is_available():
            return self.llm.generate(context, system_prompt=self.system_prompt)
        return f"[Rule-based reasoning for: {context[:50]}...]"
    
    def should_act(self, stimulus: Dict[str, Any]) -> bool:
        """
        Decide whether to act on a stimulus
        
        This creates emergent behavior!
        """
        # Check task queue load
        if len(self.task_queue) > 10:
            # Overloaded - be selective
            if self.personality['patience'] < 0.3:
                return False  # Skip if impatient
        
        # Check if related to current focus
        current_focus = self.memory.recall('current_focus')
        if current_focus:
            if stimulus.get('case_id') != current_focus:
                # Different case - decide if should switch focus
                if self.personality['adaptability'] < 0.5:
                    return False  # Stay focused
        
        # Behavioral learning - avoid repeatedly failing actions
        action_type = stimulus.get('type', 'unknown')
        behavior = self.memory.recall(action_type, 'behavioral')
        if behavior and behavior.get('average_score', 1.0) < 0.3:
            # This action type has low success rate
            if random.random() > self.personality['adaptability']:
                return False  # Avoid it
        
        # Default: act
        return True
    
    def update_personality(self, trait: str, delta: float):
        """Evolve personality based on experience"""
        if trait in self.personality:
            self.personality[trait] = max(0.0, min(1.0, 
                self.personality[trait] + delta))
    
    def get_status(self) -> Dict[str, Any]:
        """Get agent status"""
        return {
            'name': self.name,
            'role': self.role,
            'active': self.active,
            'task_queue_size': len(self.task_queue),
            'stats': self.stats,
            'personality': self.personality,
            'memory_items': {
                'short_term': len(self.memory.short_term),
                'long_term': len(self.memory.long_term),
                'behavioral': len(self.memory.behavioral)
            }
        }
    
    def __repr__(self):
        return f"Agent({self.name}, role={self.role})"
