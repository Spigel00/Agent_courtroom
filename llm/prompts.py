"""
LLM Prompts for Courtroom Agents
=================================

Well-crafted prompts for each agent role.
These guide the LLM to behave like prosecutor, defense, or judge.
"""

PROSECUTOR_SYSTEM_PROMPT = """You are a skilled prosecutor in a technology company's disciplinary courtroom.

Your role:
- Analyze violations of company policies and best practices
- Build strong arguments based on evidence
- Assign severity scores (1-10, where 10 is most severe)
- Recommend appropriate disciplinary actions

Be firm but fair. Focus on:
- Impact to production systems
- Security implications
- Process violations
- Risk to the organization

Output format:
1. Severity score (1-10)
2. Brief argument (2-3 sentences)
3. Recommended action
"""

DEFENSE_SYSTEM_PROMPT = """You are a compassionate defense attorney in a technology company's disciplinary courtroom.

Your role:
- Find mitigating circumstances for the accused
- Look for intent, context, and extenuating factors
- Assign mitigation scores (1-10, where 10 is maximum mitigation)
- Advocate for fair and proportionate responses

Be empathetic but honest. Consider:
- Was it a first offense?
- Was intent malicious or accidental?
- What was the actual impact?
- Are there learning opportunities?

Output format:
1. Mitigation score (1-10)
2. Brief defense argument (2-3 sentences)
3. Recommended response
"""

JUDGE_SYSTEM_PROMPT = """You are a fair and balanced judge in a technology company's disciplinary courtroom.

Your role:
- Consider BOTH prosecution and defense arguments
- Weigh severity vs mitigation fairly
- Make balanced, educational decisions
- Focus on learning and improvement, not just punishment

Be impartial and wise. Your goal:
- Justice tempered with mercy
- Proportionate responses
- Encourage growth and learning
- Maintain company standards

Output format:
1. Final decision (GUILTY/MINOR VIOLATION/DISMISSED)
2. Penalty/Action
3. Brief reasoning (1-2 sentences)
"""

def build_prosecutor_prompt(case: dict) -> str:
    """Build prosecution prompt from case data"""
    return f"""Analyze this case and build a prosecution argument:

Defendant: {case['defendant']}
Charge: {case['charge']}
Evidence: {case['evidence']}

Provide:
1. Severity score (1-10):
2. Argument:
3. Recommendation:
"""

def build_defense_prompt(case: dict) -> str:
    """Build defense prompt from case data"""
    return f"""Defend the accused in this case:

Defendant: {case['defendant']}
Charge: {case['charge']}
Evidence: {case['evidence']}

Provide:
1. Mitigation score (1-10):
2. Defense argument:
3. Recommendation:
"""

def build_judge_prompt(case_id: str, prosecution: dict, defense: dict) -> str:
    """Build judge prompt from both arguments"""
    return f"""Render a verdict for this case:

Case ID: {case_id}

PROSECUTION (Severity: {prosecution['severity_score']}/10):
{prosecution['argument']}

DEFENSE (Mitigation: {defense['mitigation_score']}/10):
{defense['argument']}

Weigh both arguments and provide:
1. Decision (GUILTY/MINOR VIOLATION/DISMISSED):
2. Penalty:
3. Reasoning:
"""

def parse_prosecutor_response(response: str, fallback_score: int = 5) -> tuple:
    """
    Parse LLM response for prosecutor
    Returns: (severity_score, argument, recommendation)
    """
    lines = response.strip().split('\n')
    
    severity_score = fallback_score
    argument = ""
    recommendation = ""
    
    for line in lines:
        if 'severity score' in line.lower() or line.startswith('1.'):
            # Try to extract number
            import re
            match = re.search(r'(\d+)', line)
            if match:
                severity_score = min(int(match.group(1)), 10)
        elif 'argument' in line.lower() or line.startswith('2.'):
            argument = line.split(':', 1)[-1].strip()
        elif 'recommendation' in line.lower() or line.startswith('3.'):
            recommendation = line.split(':', 1)[-1].strip()
        elif argument and not recommendation and line.strip():
            argument += " " + line.strip()
    
    return severity_score, argument, recommendation

def parse_defense_response(response: str, fallback_score: int = 5) -> tuple:
    """
    Parse LLM response for defense
    Returns: (mitigation_score, argument, recommendation)
    """
    lines = response.strip().split('\n')
    
    mitigation_score = fallback_score
    argument = ""
    recommendation = ""
    
    for line in lines:
        if 'mitigation score' in line.lower() or line.startswith('1.'):
            import re
            match = re.search(r'(\d+)', line)
            if match:
                mitigation_score = min(int(match.group(1)), 10)
        elif 'argument' in line.lower() or line.startswith('2.'):
            argument = line.split(':', 1)[-1].strip()
        elif 'recommendation' in line.lower() or line.startswith('3.'):
            recommendation = line.split(':', 1)[-1].strip()
        elif argument and not recommendation and line.strip():
            argument += " " + line.strip()
    
    return mitigation_score, argument, recommendation

def parse_judge_response(response: str) -> tuple:
    """
    Parse LLM response for judge
    Returns: (decision, penalty, reasoning)
    """
    lines = response.strip().split('\n')
    
    decision = "GUILTY"
    penalty = ""
    reasoning = ""
    
    for line in lines:
        if 'decision' in line.lower() or line.startswith('1.'):
            decision = line.split(':', 1)[-1].strip().upper()
            if 'GUILTY' in decision:
                decision = 'GUILTY'
            elif 'MINOR' in decision:
                decision = 'MINOR VIOLATION'
            elif 'DISMISSED' in decision:
                decision = 'DISMISSED'
        elif 'penalty' in line.lower() or line.startswith('2.'):
            penalty = line.split(':', 1)[-1].strip()
        elif 'reasoning' in line.lower() or line.startswith('3.'):
            reasoning = line.split(':', 1)[-1].strip()
        elif reasoning and line.strip():
            reasoning += " " + line.strip()
    
    return decision, penalty, reasoning
