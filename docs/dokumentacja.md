# Dokumentacja — Przesyłki kurierskie

## 1. Opis systemu

### 1.1. Użytkownicy

| Użytkownik | Co robi w systemie | Moduł |
|---|---|---|
| **Nadawca** | rejestruje przesyłkę z danymi odbiorcy, otrzymuje jej numer, sprawdza status swoich przesyłek | nadawcy (:8001) |
| **Kurier** | widzi przesyłki do odebrania i do doręczenia, potwierdza odbiór od nadawcy, doręczenie albo nieudaną próbę doręczenia | kuriera (:8002) |
| **Odbiorca** | po numerze przesyłki sprawdza jej bieżący status i historię | odbiorcy (:8003) |

### 1.2. Obsługiwany proces

1. Nadawca rejestruje przesyłkę — w tym momencie dostaje ona numer (np. KP261204-48213907)
2. Przesyłka pojawia się u kuriera na liście do odebrania
3. Kurier potwierdza odbiór od nadawcy — przesyłka przechodzi na listę do doręczenia
4. Kurier potwierdza doręczenie albo zgłasza nieudaną próbę (z powodem)
5. Po trzeciej nieudanej próbie przesyłka jest automatycznie zwracana do nadawcy
6. Przez cały czas odbiorca może sprawdzić status i historię przesyłki

### 1.3. Zdarzenia

Wszystkie zdarzenia trafiają do jednego tematu shipment-events (3 partycje).
Kluczem wiadomości jest numer przesyłki, więc wszystkie zdarzenia jednej przesyłki trafiają do tej samej partycji
i są odczytywane w kolejności publikacji. Zdarzenia różnych przesyłek mogą być przetwarzane równolegle.

Każde zdarzenie ma tę samą kopertę (klasa ShipmentEvent, JSON):

```json
{
  "event_id": "8b0c1f0e-6a4f-4a53-9a3e-0d8d2f7f2a11",
  "event_type": "DeliveryAttemptFailed",
  "shipment_number": "KP261204-48213907",
  "occurred_at": "2026-12-04T11:42:05.123Z",
  "source": "courier",
  "payload": { "courier_id": "kurier-01", "reason": "Brak odbiorcy pod adresem" }
}
```

| Zdarzenie | Publikuje | Kiedy | Payload |
|---|---|---|---|
| ShipmentRegistered | nadawca | rejestracja przesyłki | dane nadawcy, odbiorcy, opis |
| ShipmentPickedUp | kurier | kurier odebrał przesyłkę od nadawcy | courier_id |
| DeliveryAttemptFailed | kurier | nieudana próba doręczenia | courier_id, reason |
| ShipmentDelivered | kurier | doręczenie | courier_id |
| ShipmentReturnedToSender | kurier (automatycznie) | po 3. nieudanej próbie | failed_attempts |

### 1.4. Moduły

| Moduł | Zadania | Przechowywane dane (własna baza) | Komunikacja |
|---|---|---|---|
| **Nadawcy** (sender) | rejestracja przesyłki i nadanie numeru; lista i status przesyłek nadawcy | sender_db: sender_shipments (dane nadawcy i odbiorcy, status, liczba nieudanych prób), processed_events | REST dla nadawcy; publikuje ShipmentRegistered; konsumuje wszystkie zdarzenia (grupa sender-module) |
| **Kuriera** (courier) | listy „do odebrania” i „do doręczenia”; potwierdzanie odbioru, doręczenia i nieudanych prób; walidacja dozwolonych przejść; decyzja o zwrocie po 3 próbach | courier_db: courier_shipments (adres odbioru i doręczenia, status, licznik prób, kurier), processed_events | REST dla kuriera; publikuje ShipmentPickedUp, ShipmentDelivered, DeliveryAttemptFailed, ShipmentReturnedToSender; konsumuje wszystkie zdarzenia (grupa courier-module) |
| **Odbiorcy** (recipient) | bieżący status i historia przesyłki po numerze | recipient_db: tracked_shipments, history_entries (jeden wpis = jedno zdarzenie, unikalny event_id), processed_events | REST dla odbiorcy; nic nie publikuje; konsumuje wszystkie zdarzenia (grupa recipient-module) |

### 1.5. Przepływ polecenia (przykład: nieudana próba doręczenia)

1. Kurier (użytkownik) zgłasza nieudaną próbę doręczenia: wysyła żądanie POST /shipments/{nr}/failed-attempts
   do REST API modułu kuriera (port 8002).
2. CourierService odczytuje stan przesyłki z courier_db i sprawdza w courier.domain, czy czynność jest dozwolona
   (inaczej odpowiedź 409).
3. Moduł publikuje w Kafce zdarzenie DeliveryAttemptFailed (klucz = numer przesyłki) i od razu odpowiada 202 Accepted.
4. CourierProjection w module kuriera odbiera zdarzenie i zwiększa licznik prób. Przy trzeciej próbie sama publikuje
   ShipmentReturnedToSender z event_id.
5. Moduł odbiorcy dopisuje wpis do historii, a moduł nadawcy aktualizuje status przesyłki.

Polecenie nie zmienia bazy bezpośrednio. Stan we wszystkich modułach, także w module, który wysłał zdarzenie,
zmienia się dopiero, gdy zdarzenie wróci z Kafki.

### 1.6. Wymagania z tematu

* **Unikalny identyfikator zdarzenia** — event_id nadawany w producentach zdarzeń w shared/events.py.
* **Kolejność w obrębie przesyłki** — klucz wiadomości = numer przesyłki (KafkaEventPublisher.publish).
  Konsument przy błędzie nie przeskakuje wiadomości, tylko wraca do niej (seek) i ponawia, więc kolejność w partycji nie jest łamana.
* **Brak duplikatów przy ponownym dostarczeniu** — offset jest zatwierdzany ręcznie po przetworzeniu (at-least-once),
  więc to samo zdarzenie może przyjść drugi raz. Funkcja handle_once w *ednej transakcji zmienia model odczytu
  i zapisuje event_id w tabeli processed_events; ponowne zdarzenie o tym samym event_id jest pomijane.
  Dzięki temu nie powstaje drugi wpis w historii i nieudana próba nie jest liczona drugi raz.
* **Zwrot do nadawcy bez duplikatów** — ShipmentReturnedToSender ma identyfikator wyliczany deterministycznie.    Jest publikowany przed zatwierdzeniem transakcji: jeśli proces padnie pomiędzy,
  zdarzenie wejściowe zostanie przetworzone ponownie i powstanie zdarzenie o tym samym event_id, które konsumenci odrzucą.

### 1.7. Najważniejsze klasy

| Klasa | Plik | Rola |
|---|---|---|
| ShipmentEvent | shared/events.py | zdarzenie: unikalny event_id, typ, numer przesyłki, czas i dane; serializacja do JSON |
| KafkaEventPublisher | shared/messaging.py | publikacja zdarzeń w Kafce, kluczem wiadomości jest numer przesyłki |
| KafkaEventConsumer | shared/messaging.py | odbiór zdarzeń w osobnym wątku: ręczny commit offsetu, ponawianie po błędzie |
| handle_once() | shared/db.py | ochrona przed duplikatami: zmiana danych i zapis event_id w jednej transakcji |
| CourierService | courier/service.py | polecenia kuriera (odbiór, doręczenie, nieudana próba) z walidacją dozwolonych przejść |
| SenderProjection, CourierProjection, RecipientProjection | */projection.py | aktualizacja danych modułów na podstawie zdarzeń; projekcja kuriera decyduje o zwrocie po 3 próbach |

---

## 2. Diagramy 

### 2.1. Poziom 1 — Kontekst systemu

![Kontekst](diagrams/1-kontekst.png)

### 2.2. Poziom 2 — Kontenery

![Kontenery](diagrams/2-kontenery.png)

### 2.3. Poziom 3 — Komponenty modułu kuriera

![Komponenty modułu kuriera](diagrams/3-komponent-kurier.png)

### 2.4. Poziom 3 — Komponenty modułu nadawcy

![Komponenty modułu nadawcy](diagrams/3-komponent-nadawca.png)

### 2.5. Poziom 3 — Komponenty modułu odbiorcy

![Komponenty modułu odbiorcy](diagrams/3-komponent-odbiorca.png)

### 2.6. Poziom 4 — Kod modułu kuriera

![Kod modułu kuriera](diagrams/4-kod-kurier.png)

### 2.7. Poziom 4 — Kod modułu nadawcy

![Kod modułu nadawcy](diagrams/4-kod-nadawca.png)

### 2.8. Poziom 4 — Kod modułu odbiorcy

![Kod modułu odbiorcy](diagrams/4-kod-odbiorca.png)

---

## 3. Zalety i wady zastosowanej architektury

### Zalety

1. **Awaria jednego modułu nie zatrzymuje pozostałych, a dane nie giną.**
   Jeśli moduł odbiorcy nie działa, kurier nadal potwierdza odbiory i doręczenia, bo publikuje tylko do Kafki
   i nie czeka na odbiorcę. Po ponownym uruchomieniu odbiorca czyta zdarzenia od ostatniego zatwierdzonego offsetu
   swojej grupy recipient-module i odtwarza brakujące wpisy historii.

2. **Nowego odbiorcę zdarzeń dodaje się bez zmiany istniejących modułów.**
   Np. moduł powiadomień SMS o nieudanej próbie doręczenia wystarczy podpiąć jako nową grupę konsumentów
   do tematu shipment-events — kod CourierService się nie zmienia, bo kurier nie wie, kto czyta jego zdarzenia.

3. **Zdarzenia jednej przesyłki są przetwarzane po kolei, a różnych przesyłek równolegle.**
   Kluczem każdej wiadomości w Kafce jest numer przesyłki, więc wszystkie zdarzenia jednej przesyłki trafiają
   do tej samej partycji i są odczytywane w kolejności publikacji. Dzięki temu moduł odbiorcy nigdy nie zapisze
   w historii „Przesyłka doręczona” przed „Kurier odebrał przesyłkę”. Jednocześnie temat shipment-events ma
   3 partycje, więc przy większym ruchu można uruchomić np. trzy instancje modułu odbiorcy w grupie
   recipient-module. Kafka przydzieli każdej z nich inną partycję, czyli inne przesyłki, i nie trzeba
   dodatkowo synchronizować ich pracy.

4. **Logikę modułów można testować bez Kafki.**
   Moduły zależą od portu EventPublisher, a nie bezpośrednio od Kafki, więc w testach InMemoryEventBus
   zastępuje brokera, a bus.deliver(event) pozwala zasymulować ponowne dostarczenie (tests/test_idempotency.py).

### Wady

1. **Idempotencję trzeba zaimplementować w każdym konsumencie.**
   Kafka gwarantuje dostarczenie co najmniej raz, więc każdy moduł ma własną tabelę processed_events,
   a decyzja o zwrocie do nadawcy wymagała deterministycznego event_id, żeby powtórne
   przetworzenie trzeciej nieudanej próby nie wygenerowało drugiego, innego zdarzenia zwrotu.
   W monolicie wystarczyłaby jedna transakcja bazodanowa.

2. **Więcej infrastruktury.**
   Do uruchomienia trzech prostych modułów potrzebne są Kafka, trzy bazy i trzy procesy. Ta sama funkcjonalność
   w monolicie z jedną bazą zajęłaby wyraźnie mniej kodu.
