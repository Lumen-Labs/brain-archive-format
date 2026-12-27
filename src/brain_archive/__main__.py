import argparse
import json
import sys
import tarfile
import tempfile

import jsonschema

from .repository import Repository
from .segments import ArchiveError


def main():
    parser = argparse.ArgumentParser(prog="brain-archive")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("inspect", "verify"):
        command = commands.add_parser(name)
        command.add_argument("archive")
    arguments = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        repository = Repository(folder)
        try:
            root = repository.unpack(arguments.archive)
            action = repository.manifest if arguments.command == "inspect" else repository.verify
            print(json.dumps({"snapshot": root, **action(root)}, indent=2))
        except (ArchiveError, jsonschema.ValidationError, tarfile.TarError) as error:
            print(f"invalid archive: {error}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
