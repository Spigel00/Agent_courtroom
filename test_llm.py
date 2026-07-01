"""
Test LLM Integration
=====================

Quick script to test if Ollama is available and working.
"""

import sys
sys.path.insert(0, '.')

from llm.llm_client import get_llm_client
from llm import prompts

def test_llm():
    print("🧪 Testing LLM Integration")
    print("=" * 60)
    print()
    
    # Get LLM client
    llm = get_llm_client()
    
    if not llm.is_available():
        print("❌ LLM not available")
        print()
        print("📝 To enable LLM:")
        print("   1. Install Ollama: curl -fsSL https://ollama.com/install.sh | sh")
        print("   2. Pull a model: ollama pull llama2")
        print("   3. Check it's running: ollama list")
        print()
        print("✅ Don't worry! Agents work fine with rule-based fallback")
        return
    
    print("✅ LLM is available!")
    print()
    
    # Test a simple prompt
    print("🧪 Testing with sample case...")
    test_case = {
        'defendant': 'Test Developer',
        'charge': 'Deploying to production on Friday',
        'evidence': 'Deployed at 4:55 PM, caused weekend outage'
    }
    
    prompt = prompts.build_prosecutor_prompt(test_case)
    
    print("📤 Sending to LLM...")
    response = llm.generate(prompt, prompts.PROSECUTOR_SYSTEM_PROMPT)
    
    if response:
        print("✅ LLM Response:")
        print("-" * 60)
        print(response)
        print("-" * 60)
        print()
        print("🎉 LLM integration working perfectly!")
        print("   Agents will use AI-powered reasoning")
    else:
        print("❌ LLM failed to respond")
        print("   Agents will use rule-based fallback")


if __name__ == "__main__":
    test_llm()
