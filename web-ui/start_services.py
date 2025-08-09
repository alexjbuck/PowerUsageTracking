#!/usr/bin/env python3
"""
Startup script for Power Usage Tracking Web UI

This script starts both the Rust web UI and the Python data API.
"""

import subprocess
import time
import sys
import os
from pathlib import Path

def main():
    print("🚀 Starting Power Usage Tracking Services...")
    
    # Change to the web-ui directory
    os.chdir(Path(__file__).parent)
    
    # Start the Python data API
    print("📊 Starting Python Data API...")
    data_api_process = subprocess.Popen([
        sys.executable, "data_api.py"
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    
    # Wait a moment for the API to start
    time.sleep(2)
    
    # Start the Rust web UI
    print("🌐 Starting Rust Web UI...")
    web_ui_process = subprocess.Popen([
        "cargo", "run"
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    
    print("\n✅ Services started!")
    print("📊 Data API: http://localhost:5001")
    print("🌐 Web UI: http://localhost:8080")
    print("📈 Visualization: http://localhost:8080/visualization")
    print("\nPress Ctrl+C to stop all services...")
    
    try:
        # Wait for both processes
        data_api_process.wait()
        web_ui_process.wait()
    except KeyboardInterrupt:
        print("\n🛑 Stopping services...")
        data_api_process.terminate()
        web_ui_process.terminate()
        print("✅ Services stopped.")

if __name__ == "__main__":
    main() 