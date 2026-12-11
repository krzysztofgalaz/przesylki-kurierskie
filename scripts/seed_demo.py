import time

import httpx

SENDER = "http://localhost:8001"
COURIER = "http://localhost:8002"
RECIPIENT = "http://localhost:8003"
COURIER_ID = "kurier-01"

SHIPMENTS = [
    ({"name": "Księgarnia Literka", "address": "ul. Długa 5, 00-238 Warszawa", "phone": "+48 22 111 22 33"},
     {"name": "Anna Nowak", "address": "ul. Polna 12/4, 30-001 Kraków", "phone": "+48 600 100 200"},
     "Książki, 2 kg"),
    ({"name": "Sklep Elektro", "address": "ul. Prosta 1, 50-001 Wrocław", "phone": "+48 71 333 44 55"},
     {"name": "Piotr Zieliński", "address": "ul. Leśna 3, 80-001 Gdańsk", "phone": "+48 601 200 300"},
     "Słuchawki"),
    ({"name": "Sklep Elektro", "address": "ul. Prosta 1, 50-001 Wrocław", "phone": "+48 71 333 44 55"},
     {"name": "Marek Wiśniewski", "address": "ul. Krótka 8, 60-001 Poznań", "phone": "+48 602 300 400"},
     "Ładowarka"),
    ({"name": "Jan Kowalski", "address": "ul. Ogrodowa 7, 90-001 Łódź", "phone": "+48 603 400 500"},
     {"name": "Ewa Kowalska", "address": "ul. Morska 2, 81-001 Gdynia", "phone": "+48 604 500 600"},
     "Prezent urodzinowy"),
    ({"name": "Księgarnia Literka", "address": "ul. Długa 5, 00-238 Warszawa", "phone": "+48 22 111 22 33"},
     {"name": "Tomasz Lewandowski", "address": "ul. Szkolna 9, 20-001 Lublin", "phone": "+48 605 600 700"},
     "Podręczniki"),
]

def wait_for(url: str, condition, timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = httpx.get(url)
        if r.status_code == 200 and condition(r.json()):
            return r.json()
        time.sleep(0.3)
    raise TimeoutError(f"Nie doczekano się oczekiwanego stanu: {url}")


def courier_state(client: httpx.Client, number: str, status: str, attempts: int | None = None) -> None:
    wait_for(f"{COURIER}/shipments/{number}",
             lambda s: s["status"] == status and (attempts is None or s["failed_attempts"] == attempts))


def main() -> None:
    with httpx.Client(timeout=15) as c:
        numbers = []
        for sender, recipient, description in SHIPMENTS:
            r = c.post(f"{SENDER}/shipments", json={"sender": sender, "recipient": recipient, "description": description})
            r.raise_for_status()
            numbers.append(r.json()["shipment_number"])
        for n in numbers:
            courier_state(c, n, "REGISTERED")
        print("Zarejestrowano przesyłki:", ", ".join(numbers))

        delivered, one_fail, returned, in_delivery, registered = numbers

        for n in (delivered, one_fail, returned, in_delivery):
            c.post(f"{COURIER}/shipments/{n}/pickup", json={"courier_id": COURIER_ID}).raise_for_status()
            courier_state(c, n, "PICKED_UP")

        c.post(f"{COURIER}/shipments/{delivered}/delivery", json={"courier_id": COURIER_ID}).raise_for_status()

        c.post(f"{COURIER}/shipments/{one_fail}/failed-attempts",
               json={"courier_id": COURIER_ID, "reason": "Brak odbiorcy pod adresem"}).raise_for_status()

        reasons = ["Brak odbiorcy pod adresem", "Zamknięta brama", "Odbiorca nie odbiera telefonu"]
        for i, reason in enumerate(reasons, start=1):
            c.post(f"{COURIER}/shipments/{returned}/failed-attempts",
                   json={"courier_id": COURIER_ID, "reason": reason}).raise_for_status()
            courier_state(c, returned, "RETURNED_TO_SENDER" if i == 3 else "DELIVERY_FAILED", attempts=i)

        wait_for(f"{RECIPIENT}/shipments/{delivered}", lambda s: s["status"] == "DELIVERED")
        wait_for(f"{RECIPIENT}/shipments/{returned}", lambda s: s["status"] == "RETURNED_TO_SENDER")

    print()
    print(f"  {delivered}  -> DELIVERED (doręczona)")
    print(f"  {one_fail}  -> DELIVERY_FAILED (1 nieudana próba)")
    print(f"  {returned}  -> RETURNED_TO_SENDER (3 nieudane próby)")
    print(f"  {in_delivery}  -> PICKED_UP (w doręczeniu)")
    print(f"  {registered}  -> REGISTERED (czeka na odbiór)")
    print()
    print(f"Historia przesyłki: {RECIPIENT}/shipments/{returned}")

if __name__ == "__main__":
    main()
