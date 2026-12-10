"""Write the SHA-256 artifact manifest consumed by model deployment."""

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="immutable model export directory")
    args = parser.parse_args()
    root = args.directory.resolve()
    if not root.is_dir():
        parser.error("model export directory does not exist")
    output = root / "model-manifest.json"
    files = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            parser.error(f"symbolic links are not supported: {path.relative_to(root)}")
        if path == output or path.is_dir():
            continue
        if not path.is_file():
            parser.error(f"unsupported artifact: {path.relative_to(root)}")
        with path.open("rb") as stream:
            files[path.relative_to(root).as_posix()] = hashlib.file_digest(
                stream, "sha256"
            ).hexdigest()
    if not files:
        parser.error("model export directory contains no artifacts")
    payload = (
        json.dumps(files, sort_keys=True, ensure_ascii=False, indent=2) + "\n"
    ).encode()
    with tempfile.NamedTemporaryFile(dir=root, delete=False) as pending:
        temp_path = Path(pending.name)
        try:
            pending.write(payload)
            pending.close()
            os.replace(temp_path, output)
        finally:
            temp_path.unlink(missing_ok=True)
    print(hashlib.sha256(payload).hexdigest())


if __name__ == "__main__":
    main()
