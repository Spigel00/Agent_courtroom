#!/bin/bash
# Run all agents simultaneously in the background

echo "🏛️  Starting Kafka Courtroom System"
echo "===================================="
echo ""

# Kill any existing agents
pkill -f "python agents/"

# Start each agent in a new terminal or background
echo "Starting Prosecutor Agent..."
gnome-terminal --title="Prosecutor" -- bash -c "cd $(pwd) && source venv/bin/activate && python agents/prosecutor.py; exec bash" 2>/dev/null || \
xterm -title "Prosecutor" -e "bash -c 'cd $(pwd) && source venv/bin/activate && python agents/prosecutor.py; exec bash'" 2>/dev/null || \
echo "   ⚠️  Could not open terminal. Run manually: python agents/prosecutor.py" &

sleep 1

echo "Starting Defense Agent..."
gnome-terminal --title="Defense" -- bash -c "cd $(pwd) && source venv/bin/activate && python agents/defense.py; exec bash" 2>/dev/null || \
xterm -title "Defense" -e "bash -c 'cd $(pwd) && source venv/bin/activate && python agents/defense.py; exec bash'" 2>/dev/null || \
echo "   ⚠️  Could not open terminal. Run manually: python agents/defense.py" &

sleep 1

echo "Starting Judge Agent..."
gnome-terminal --title="Judge" -- bash -c "cd $(pwd) && source venv/bin/activate && python agents/judge.py; exec bash" 2>/dev/null || \
xterm -title "Judge" -e "bash -c 'cd $(pwd) && source venv/bin/activate && python agents/judge.py; exec bash'" 2>/dev/null || \
echo "   ⚠️  Could not open terminal. Run manually: python agents/judge.py" &

echo ""
echo "✅ All agents starting!"
echo ""
echo "💡 To publish a new case:"
echo "   python quick_case.py"
echo ""
echo "💡 To view system status:"
echo "   python system_overview.py"
