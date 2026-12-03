"""Sondă de sănătate pentru HEALTHCHECK-ul din Docker (increment 4).

    python -m sds.healthcheck http://127.0.0.1:8001/health/ready
    python -m sds.healthcheck --print http://127.0.0.1:8003/health/ready     # afișează și corpul (diagnostic)

Cod de ieșire 0 dacă endpoint-ul răspunde 200 în `--timeout` secunde, altfel 1. Folosește doar biblioteca
standard: imaginile slim nu au curl, iar sonda nu trebuie să depindă de pachetele aplicației.
"""

from __future__ import annotations

import argparse
import sys
import urllib.error
import urllib.request


def probe(url: str, timeout_s: float = 2.0, *, show: bool = False) -> int:
    request = urllib.request.Request(url, headers={"User-Agent": "sds-healthcheck"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # sonda locală nu trece prin proxy
    try:
        with opener.open(request, timeout=timeout_s) as response:
            if show:
                print(response.read().decode("utf-8"))
            return 0 if response.status == 200 else 1
    except urllib.error.HTTPError as exc:
        if show:
            print(exc.read().decode("utf-8", errors="replace"))
        return 1
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        if show:
            print(f'{{"status": "unreachable", "error": "{type(exc).__name__}"}}')
        return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("url")
    parser.add_argument("--timeout", type=float, default=2.0)
    parser.add_argument("--print", dest="show", action="store_true", help="afișează corpul răspunsului")
    args = parser.parse_args(argv)
    return probe(args.url, args.timeout, show=args.show)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
