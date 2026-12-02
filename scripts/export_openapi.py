"""Exportă contractele OpenAPI în contracts/ și refuză exportul unei modificări incompatibile.

    python scripts/export_openapi.py            # actualizează fișierele dacă modificarea este compatibilă
    python scripts/export_openapi.py --check    # nu scrie nimic; cod de ieșire 1 dacă codul diferă de contract
    python scripts/export_openapi.py --allow-breaking   # doar împreună cu o versiune nouă (v2) a API-ului
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sds.contract_compat import breaking_changes, surface  # noqa: E402
from sds.openapi_export import CONTRACT_FILES, current_openapi  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--allow-breaking", action="store_true")
    args = parser.parse_args()

    status = 0
    for name, doc in current_openapi().items():
        path = ROOT / CONTRACT_FILES[name]
        new_surface = surface(doc)
        if path.exists():
            old_doc = json.loads(path.read_text(encoding="utf-8"))
            old_surface = surface(old_doc)
            if old_surface == new_surface:
                print(f"{name}: contract neschimbat (versiunea {new_surface['version']})")
                continue
            problems = breaking_changes(old_surface, new_surface)
            if problems:
                print(f"{name}: MODIFICĂRI INCOMPATIBILE față de {path.name}:")
                for p in problems:
                    print(f"  - {p}")
                if not args.allow_breaking:
                    print("  -> publicați o versiune nouă (/v2, schemaVersion 2) în loc să modificați v1.")
                    status = 1
                    continue
            elif old_surface["version"] == new_surface["version"]:
                print(f"{name}: modificare compatibilă, dar versiunea a rămas {new_surface['version']}: "
                      "creșteți versiunea minoră (API_VERSION).")
                status = 1
                continue
            if args.check:
                print(f"{name}: codul diferă de contractul din {path.name}")
                status = 1
                continue
        elif args.check:
            print(f"{name}: lipsește {path}")
            status = 1
            continue
        path.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"{name}: scris {path.relative_to(ROOT)} (versiunea {new_surface['version']})")
    return status


if __name__ == "__main__":
    sys.exit(main())
