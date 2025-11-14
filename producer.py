import threading, subprocess

scripts = [
    
    "tiki.py"
]

def run(script):
    print(f" Running {script}")
    subprocess.run(["python", script])

threads = []
for s in scripts:
    t = threading.Thread(target=run, args=(s,))
    t.start()
    threads.append(t)

for t in threads:
    t.join()
