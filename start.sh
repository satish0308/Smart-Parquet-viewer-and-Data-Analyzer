#!/bin/bash
# Start Parquet Explorer Fast

echo "🚀 Starting Parquet Explorer Fast..."
echo "====================================="

# Activate conda environment if available, else venv
if [ -d "/home/satish/anaconda3/envs/parquet-fast" ]; then
    echo "Activating conda environment 'parquet-fast'..."
    eval "$(/home/satish/anaconda3/bin/conda shell.bash hook)"
    conda activate parquet-fast
elif [ -d "venv" ]; then
    source venv/bin/activate
else
    echo "Creating virtual environment..."
    python3 -m venv venv
    source venv/bin/activate
    echo "Installing dependencies..."
    pip install -r requirements.txt --quiet
fi

# Run the application
echo "Starting server on http://localhost:8080"
echo "Press Ctrl+C to stop"
echo "====================================="

python main.py
