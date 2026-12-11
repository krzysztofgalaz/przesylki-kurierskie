# Przesyłki kurierskie

## Wymagania

| Narzędzie | Wersja |
|---|---|
| Python | 3.12 lub nowszy  |
| Docker + Docker Compose | Docker Desktop 4.x / Compose v2 |

Wolne porty: `9092` (Kafka), `5433` (PostgreSQL), `8080` (Kafka UI), `8001–8003` (moduły).

## Uruchomienie

### 1. Infrastruktura (Kafka + PostgreSQL)

```bash
docker compose up -d
```

Uruchamia Kafkę, PostgreSQL z trzema bazami (`sender_db`, `courier_db`, `recipient_db`)
oraz Kafka UI pod adresem http://localhost:8080 (podgląd tematu `shipment-events`).

### 2. Środowisko Pythona

Windows:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Moduły

Wszystkie trzy naraz (każdy jako osobny proces):

```bash
python run_all.py
```

albo każdy w osobnym terminalu:

```bash
uvicorn sender.main:app --port 8001
uvicorn courier.main:app --port 8002
uvicorn recipient.main:app --port 8003
```

Tabele w bazach i temat w Kafce (3 partycje) tworzą się automatycznie przy starcie.

| Moduł | Swagger |
|---|---|
| Nadawca | http://localhost:8001/docs |
| Kurier | http://localhost:8002/docs |
| Odbiorca | http://localhost:8003/docs |

### 4. Dane startowe 

Przy działających modułach, w drugim terminalu:

```bash
python -m scripts.seed_demo
```

Skrypt przez REST API tworzy 5 przesyłek w różnych stanach (doręczona, 1 nieudana próba, zwrócona po 3 próbach,
w doręczeniu, czekająca na odbiór) i wypisuje ich numery.
