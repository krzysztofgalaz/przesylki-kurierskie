"""Uruchamia wszystkie trzy moduły jako OSOBNE procesy (Ctrl+C zatrzymuje wszystkie).

    python run_all.py

Nadawca:  http://localhost:8001/docs
Kurier:   http://localhost:8002/docs
Odbiorca: http://localhost:8003/docs
"""
import subprocess
import sys
import time

MODULES = [
    ("sender.main:app", 8001),
    ("courier.main:app", 8002),
    ("recipient.main:app", 8003),
]


def main() -> None:
    processes = [
        subprocess.Popen([sys.executable, "-m", "uvicorn", app, "--port", str(port)])
        for app, port in MODULES
    ]
    print("Moduły uruchomione: nadawca :8001, kurier :8002, odbiorca :8003 (Ctrl+C - stop)")
    try:
        while all(p.poll() is None for p in processes):
            time.sleep(1)
        print("Jeden z modułów zakończył działanie - zatrzymuję pozostałe.")
    except KeyboardInterrupt:
        pass
    finally:
        for p in processes:
            p.terminate()
        for p in processes:
            p.wait()


if __name__ == "__main__":
    main()
