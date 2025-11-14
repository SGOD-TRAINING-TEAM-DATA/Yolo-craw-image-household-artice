import threading
import subprocess
import sys
import time

def run_consumer():
    time.sleep(1) 
    print("▶ Consumer starting...")
    subprocess.run([sys.executable, "consumer.py"])

def run_producer():
    print("▶ Producer starting...")
    subprocess.run([sys.executable, "producer.py"])

if __name__ == "__main__":
    print(" Starting system...")

    t1 = threading.Thread(target=run_consumer)
    t2 = threading.Thread(target=run_producer)

    t1.start()
    t2.start()

    t1.join()
    t2.join()
