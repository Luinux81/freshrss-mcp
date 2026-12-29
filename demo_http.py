#!/usr/bin/env python3
"""Demo script to show FreshRSS MCP server running in HTTP mode."""

import contextlib
import subprocess
import sys
import time
import os

def demo_http_server():
    """Demonstrate the HTTP server running. Returns the exit code."""
    print("=" * 60)
    print("🚀 FreshRSS MCP Server - HTTP Mode Demo")
    print("=" * 60)
    print()
    print("📍 Server will run on: http://localhost:8000")
    print("🔧 Virtual environment: ACTIVATED")
    print("📡 Transport: Streamable HTTP")
    print("🛠️  Tools: 13 FreshRSS management tools")
    print()
    
    # Start the server
    print("⏳ Starting server...")
    # The server writes straight to the terminal: a pipe nobody reads would block it.
    proc = subprocess.Popen(['freshrss-mcp', '--http'])
    try:
        # Give it time to start
        time.sleep(3)
        if proc.poll() is not None:
            print(f"❌ Server exited with code {proc.returncode}")
            return 1
        interrupted = show_usage_and_wait()
        # Ctrl+C reaches the server too, so its exit is only a failure otherwise.
        if not interrupted and proc.poll() is not None:
            print(f"❌ Server exited with code {proc.returncode}")
            return 1
        return 0
    finally:
        stop(proc)


def stop(proc):
    """Stop first and report afterwards: a broken stdout must not leave the server running."""
    if proc.poll() is not None:
        return
    forced = False
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        pass
    finally:
        # Also reached if the wait itself is interrupted.
        if proc.poll() is None:
            forced = True
            proc.kill()
            proc.wait()
    say("   Server forcefully stopped" if forced else "✅ Server stopped successfully!")
    say("=" * 60)


def say(text):
    with contextlib.suppress(OSError, ValueError):
        print(text)


def show_usage_and_wait():
    """Returns True if the wait ended with Ctrl+C."""
    print("⏳ Process started; availability has not been checked.")
    print()
    print("📋 Server Information:")
    print("   • URL: http://localhost:8000")
    print("   • MCP Endpoint: http://localhost:8000/mcp")
    print("   • Protocol: Streamable HTTP")
    print()
    
    print("🎯 Usage Options:")
    print("   1. For MCP clients: Connect to http://localhost:8000/mcp")
    print("   2. For SSE transport, run instead: freshrss-mcp --sse")
    print()
    
    print("🔧 Claude Desktop Config (HTTP mode):")
    print('   {')
    print('     "mcpServers": {')
    print('       "freshrss": {')
    print('         "command": "freshrss-mcp",')
    print('         "args": ["--http"],')
    print('         "env": {')
    print('           "FRESHRSS_URL": "https://your-instance.com",')
    print('           "FRESHRSS_EMAIL": "your-email",')
    print('           "FRESHRSS_API_PASSWORD": "your-api-password"')
    print('         }')
    print('       }')
    print('     }')
    print('   }')
    print()
    
    print("⏹️  Press Enter to stop the server (or Ctrl+C)...")
    
    try:
        input()
    except KeyboardInterrupt:
        print()
        return True
    except EOFError:
        print()
    return False

if __name__ == "__main__":
    sys.exit(demo_http_server())