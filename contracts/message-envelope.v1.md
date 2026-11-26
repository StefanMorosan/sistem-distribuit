# Contract: envelope de mesaj, versiunea 1

Implementare: `src/sds/contracts.py` (funcția `validate`). Teste: `tests/test_contracts.py`.

## Câmpuri obligatorii

| Câmp            | Tip    | Reguli                                                        |
|-----------------|--------|---------------------------------------------------------------|
| `messageId`     | string | identificator stabil, nevid; generat de producător (UUID v4)  |
| `correlationId` | string | nevid; propagat prin API, broker, consumator și log-uri       |
| `messageType`   | string | un tip din tabelul de mai jos                                 |
| `schemaVersion` | int    | `1` (boolean-urile nu sunt acceptate)                         |
| `occurredAt`    | string | ISO 8601 în UTC, cu sufixul `Z`, de ex. `2026-11-26T13:12:04.480Z` |
| `payload`       | object | conținutul, validat în funcție de `messageType`               |

Câmpurile necunoscute sunt **ignorate**. Un consumator v1 acceptă mesaje v1 care conțin câmpuri noi.

## Tipuri de mesaje

### `order.submitted` (schemaVersion 1)

```json
{
  "messageId": "6f1c2a3e-0000-4000-8000-000000000001",
  "correlationId": "corr-42",
  "messageType": "order.submitted",
  "schemaVersion": 1,
  "occurredAt": "2026-11-26T13:12:04.480Z",
  "payload": { "orderId": "ORD-1", "amountCents": 1250 }
}
```

| Câmp payload  | Tip    | Reguli            |
|---------------|--------|-------------------|
| `orderId`     | string | nevid             |
| `amountCents` | int    | nu poate fi negativ |

## Semantica erorilor (face parte din contract)

| Cod                          | Când                                        | Tratament                              |
|------------------------------|---------------------------------------------|----------------------------------------|
| `INVALID_MESSAGE`            | câmp lipsă, tip greșit, timestamp fără UTC  | permanentă: dead letter, fără retry    |
| `UNSUPPORTED_SCHEMA_VERSION` | `schemaVersion` necunoscut                  | permanentă: dead letter, fără retry    |
| `UNSUPPORTED_MESSAGE_TYPE`   | `messageType` necunoscut                    | permanentă: dead letter, fără retry    |
| `EFFECT_TEMPORARILY_UNAVAILABLE` | baza efectului este temporar indisponibilă | tranzitorie: retry cu backoff și jitter, cel mult `SDS_MAX_ATTEMPTS` |
| `MAX_ATTEMPTS_EXCEEDED`      | încercările au fost epuizate                | dead letter                            |

## Reguli de evoluție

- Modificare compatibilă (câmp nou opțional): rămâne `schemaVersion` 1.
- Modificare incompatibilă (schimbare de tip, câmp obligatoriu nou, semantică schimbată): `schemaVersion` 2, cu validare separată. Consumatorii v1 resping mesajele v2 cu `UNSUPPORTED_SCHEMA_VERSION` și nu se blochează în retry.
- Teste de compatibilitate: `test_unknown_extra_fields_are_tolerated_for_forward_compatibility` și testele de validare din `tests/test_contracts.py`.
