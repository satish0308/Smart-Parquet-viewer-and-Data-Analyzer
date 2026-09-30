#!/bin/bash
# Start Parquet Explorer Fast

echo "🚀 Starting Parquet Explorer Fast..."
echo "====================================="

# Activate conda environment if available, else venv
if command -v conda &> /dev/null && conda info --envs | grep -q "parquet-fast"; then
    echo "Activating conda environment 'parquet-fast'..."
    eval "$(conda shell.bash hook)"
    conda activate parquet-fast
elif [ -n "$CONDA_PREFIX" ] && [ -d "$CONDA_PREFIX/envs/parquet-fast" ]; then
    eval "$(conda shell.bash hook)"
    conda activate parquet-fast
elif [ -d "$HOME/anaconda3/envs/parquet-fast" ]; then
    eval "$($HOME/anaconda3/bin/conda shell.bash hook)"
    conda activate parquet-fast
elif [ -d "$HOME/miniconda3/envs/parquet-fast" ]; then
    eval "$($HOME/miniconda3/bin/conda shell.bash hook)"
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
