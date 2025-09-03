#!/usr/bin/env python3
"""
Minimal performance test: 10M messages, 10 seconds processing
"""
import subprocess
import time
import signal
import sys
import os
import argparse

def clear_data():
    """Clear database"""
    print("🧹 Clearing database...")
    try:
        subprocess.run([
            "python3", "-c", 
            """
import duckdb
conn = duckdb.connect('md:my_db')
try:
    conn.execute("DELETE FROM my_db.events")
    conn.execute("DELETE FROM my_db.events_metadata") 
    print("Database cleared")
except:
    print("Could not clear - continuing")
conn.close()
            """
        ], timeout=10)
    except:
        print("⚠️  Database clear failed - continuing anyway")

def publish_data(num_messages):
    """Publish messages to Kafka"""
    print(f"📤 Publishing {num_messages:,} messages...")
    
    start_time = time.time()
    result = subprocess.run([
        "python3", "cmd/publish-test-data.py", 
        f"--num-messages={num_messages}",
        "--topic=input-user-clicks-motherduck-2"
    ], capture_output=True, text=True)
    
    publish_time = time.time() - start_time
    
    if result.returncode == 0:
        print(f"✅ Published {num_messages:,} messages in {publish_time:.1f}s")
        return True
    else:
        print(f"❌ Publishing failed: {result.stderr}")
        return False

def count_processed():
    """Count processed messages in database"""
    try:
        result = subprocess.run([
            "python3", "-c",
            """
import duckdb
conn = duckdb.connect('md:my_db')
count = conn.execute("SELECT COUNT(*) FROM my_db.events").fetchone()[0]
print(count)
conn.close()
            """
        ], capture_output=True, text=True, timeout=5)
        
        if result.returncode == 0:
            return int(result.stdout.strip())
    except:
        print("⚠️  Count query failed")
        pass
    return 0

def run_consumer(config_file, duration_seconds):
    """Run consumer for specified duration with countdown"""
    print(f"🚀 Running consumer for {duration_seconds} seconds...")
    
    # Start consumer
    process = subprocess.Popen([
        "python3", "cmd/sql-flow.py", "run", config_file
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    
    # Countdown timer
    for remaining in range(duration_seconds, 0, -1):
        # Show progress with current count
        current_count = count_processed()
        print(f"⏱️  {remaining:2d}s remaining | Processed so far: {current_count:,} messages", end='\r')
        time.sleep(1)
    
    print(f"⏱️   0s remaining | Final processing...              ")  # Clear the line
    
    # Stop consumer
    print("⏹️  Stopping consumer...")
    process.terminate()
    
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        print("🔨 Force killing consumer...")
        process.kill()
    
    return True

def main():
    print("🎯 Minimal Performance Test")
    print("=" * 40)
    print("📊 10M messages → 10 seconds processing")
    print()
    
    # Handle Ctrl+C
    def signal_handler(sig, frame):
        print("\n⏹️  Interrupted by user")
        sys.exit(0)
    signal.signal(signal.SIGINT, signal_handler)
    
    #make config file configurable
    parser = argparse.ArgumentParser(description="Run performance test with configurable config file.")
    parser.add_argument("--config-file", type=str, default="dev/config/examples/perf-test-two-step.yml",
                        help="Path to the configuration file.")
    args = parser.parse_args()
    config_file = args.config_file
        
    # Step 1: Clear database
    clear_data()
    initial_count = count_processed()
    print(f"Initial count: {initial_count}")
    
    # Step 2: Publish 10M messages
    # if not publish_data(10_000_000):
    #     return
    
    # Step 3: Run consumer for 10 seconds
    start_time = time.time()
    run_consumer(config_file, 10)
    end_time = time.time()
    
    actual_runtime = end_time - start_time
    
    # Step 4: Count results
    final_count = count_processed()
    processed = final_count - initial_count
    
    # Step 5: Calculate throughput
    throughput = processed / actual_runtime if actual_runtime > 0 else 0
    
    # Results
    print()
    print("📈 RESULTS")
    print("=" * 40)
    print(f"Runtime: {actual_runtime:.1f}s")
    print(f"Messages processed: {processed:,}")
    print(f"Throughput: {throughput:,.0f} msgs/sec")
    print(f"Processing rate: {(processed/10_000_000)*100:.2f}%")

    # print batch size and config file
    batch_size = os.getenv("SQLFLOW_BATCH_SIZE", "not set")
    print(f"Batch size: {batch_size}")
    print(f"Config file: {config_file}")

    if processed > 0:
        print(f"Time to process all 10M: {(10_000_000/throughput)/60:.1f} minutes (estimated)")

if __name__ == "__main__":
    main()