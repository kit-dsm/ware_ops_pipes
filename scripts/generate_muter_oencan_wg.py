import argparse
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "instances" / "MuterOencan"
TARGET = ROOT / "data" / "instances" / "MuterOencanWG"

REPLACEMENTS = {
    b"DISTANCE_TOP_TO_CELL : 1": b"DISTANCE_TOP_TO_CELL : 1.5",
    b"DISTANCE_BOTTOM_TO_CELL : 1": b"DISTANCE_BOTTOM_TO_CELL : 1.5",
}


def convert(data: bytes) -> bytes:
    for old, new in REPLACEMENTS.items():
        if data.count(old) != 1:
            raise ValueError(f"Expected exactly one occurrence of {old!r}")
        data = data.replace(old, new)
    return data


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate Muter--Oencan instances with WG distances."
    )
    parser.add_argument("--source", type=Path, default=SOURCE)
    parser.add_argument("--target", type=Path, default=TARGET)
    return parser.parse_args()


def main():
    args = parse_args()
    args.target.mkdir(parents=True, exist_ok=True)

    files = sorted(args.source.glob("*.txt"))
    if len(files) != 270:
        raise ValueError(
            f"Expected 270 Muter--Oencan files in {args.source}, found {len(files)}"
        )

    for src in files:
        dst = args.target / src.name
        dst.write_bytes(convert(src.read_bytes()))


if __name__ == "__main__":
    main()
