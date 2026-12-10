"""Verify a running console serves its pages and shared assets over HTTP."""

import argparse
import sys
from urllib.request import urlopen

PAGES = ("/", "/cluster", "/models", "/benchmark")
ASSETS = {
    "/static/console.css": "text/css",
    "/static/console.js": "application/javascript",
}


def verify(base):
    def read(path, expected_type):
        try:
            response = urlopen(base + path, timeout=5)
        except OSError as error:
            raise OSError(f"{path}: {error}") from error
        with response:
            if (
                response.status != 200
                or response.headers.get_content_type() != expected_type
            ):
                raise ValueError(f"{path}: expected HTTP 200 with {expected_type}")
            body = response.read()
            if not body.strip():
                raise ValueError(f"{path}: empty response")
            return body

    for path, content_type in ASSETS.items():
        read(path, content_type)
    for page in PAGES:
        html = read(page, "text/html")
        for asset in ASSETS:
            if f'"{asset}"'.encode() not in html:
                raise ValueError(f"{page}: missing reference to {asset}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_url", help="For example, http://127.0.0.1:8765")
    args = parser.parse_args(argv)
    try:
        verify(args.base_url.rstrip("/"))
    except (OSError, ValueError) as error:
        print(
            f"Console delivery check failed for {args.base_url}: {error}",
            file=sys.stderr,
        )
        return 1
    print(
        f"Console delivery verified at {args.base_url}: four HTML routes, CSS and JavaScript"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
