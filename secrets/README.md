# Secrete locale

Fișierele din acest folder NU se comit (`.gitignore`). Se generează cu:

    python scripts/generate_secrets.py

| Fișier | Folosit de | Rol |
|--------|------------|-----|
| `payment_api_token.txt` | Payment Service, payment worker | token Bearer pentru apelul worker → Payment Service |

În `compose.yaml` fișierul este montat ca Docker secret la `/run/secrets/payment_api_token`. Serviciile
îl citesc prin `SDS_PAYMENT_API_TOKEN_FILE`; valoarea nu apare în variabilele de mediu ale containerului,
în imagine sau în log-uri.
