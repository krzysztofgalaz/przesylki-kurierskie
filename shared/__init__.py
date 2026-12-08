"""Kod wspólny dla wszystkich modułów: kontrakt zdarzeń, obsługa Kafki, idempotencja.

Moduły nie importują się nawzajem - jedyną rzeczą, którą współdzielą, jest
ten pakiet (czyli "język" zdarzeń) oraz temat w Kafce.
"""
