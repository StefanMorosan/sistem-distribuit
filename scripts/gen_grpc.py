"""Generează codul Python din contracts/broker_v1.proto în src/sds/msgbroker/grpc_gen/.

    python scripts/gen_grpc.py          # regenerează
    python scripts/gen_grpc.py --check  # eșuează dacă codul din repository nu corespunde contractului (rulat în CI)

Codul generat este păstrat în repository, ca sistemul să pornească fără grpcio-tools (doar cu grpcio + protobuf).
"""

from __future__ import annotations

import argparse
import filecmp
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROTO = ROOT / "contracts" / "broker_v1.proto"
TARGET = ROOT / "src" / "sds" / "msgbroker" / "grpc_gen"
FILES = ("broker_v1_pb2.py", "broker_v1_pb2_grpc.py", "broker_v1_pb2.pyi")


def generate(out: Path) -> None:
    from grpc_tools import protoc

    # Maparea face ca importurile generate să fie absolute: `from sds.msgbroker.grpc_gen import broker_v1_pb2`.
    code = protoc.main([
        "grpc_tools.protoc",
        f"-Isds/msgbroker/grpc_gen={PROTO.parent}",
        f"--python_out={out}",
        f"--pyi_out={out}",
        f"--grpc_python_out={out}",
        f"sds/msgbroker/grpc_gen/{PROTO.name}",
    ])
    if code != 0:
        raise SystemExit(f"protoc a eșuat cu codul {code}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp)
        generate(out)
        produced = out / "sds" / "msgbroker" / "grpc_gen"
        if args.check:
            stale = [name for name in FILES
                     if not (TARGET / name).exists() or not filecmp.cmp(produced / name, TARGET / name, shallow=False)]
            if stale:
                print("Codul gRPC nu corespunde contractului: " + ", ".join(stale), file=sys.stderr)
                print("Rulează: python scripts/gen_grpc.py", file=sys.stderr)
                return 1
            print("Codul gRPC corespunde contracts/broker_v1.proto.")
            return 0
        TARGET.mkdir(parents=True, exist_ok=True)
        for name in FILES:
            shutil.copyfile(produced / name, TARGET / name)
        (TARGET / "__init__.py").write_text('"""Cod generat din contracts/broker_v1.proto. Nu se editează de mână."""\n',
                                            encoding="utf-8")
    print(f"Generat în {TARGET.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
