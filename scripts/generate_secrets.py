"""Generează secretele locale în secrets/ (increment 4). Nu suprascrie un secret existent.

    python scripts/generate_secrets.py            # creează ce lipsește
    python scripts/generate_secrets.py --rotate   # generează valori noi (serviciile trebuie repornite)

Valorile nu sunt afișate. Fișierele sunt ignorate de git.
"""

from __future__ import annotations

import argparse
import os
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SECRETS = {"payment_api_token.txt": lambda: secrets.token_urlsafe(32)}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rotate", action="store_true")
    parser.add_argument("--dir", default=str(ROOT / "secrets"))
    args = parser.parse_args()
    folder = Path(args.dir)
    folder.mkdir(parents=True, exist_ok=True)
    for name, make in SECRETS.items():
        path = folder / name
        if path.exists() and not args.rotate:
            print(f"{path.relative_to(ROOT) if path.is_relative_to(ROOT) else path}: există, nemodificat")
            continue
        path.write_text(make() + "\n", encoding="utf-8")
        # 0644: containerele rulează ca utilizator fără privilegii (uid 10001), iar Docker Compose (fără Swarm)
        # montează secretul cu permisiunile de pe gazdă. Pe o mașină partajată, restrângeți accesul la folder.
        os.chmod(path, 0o644)
        print(f"{path.relative_to(ROOT) if path.is_relative_to(ROOT) else path}: generat")
    return 0


if __name__ == "__main__":
    sys.exit(main())
