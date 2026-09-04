import argparse
from pathlib import Path
from shutil import copy2


ROOT = Path(__file__).resolve().parents[1]
INSTANCE_DIR = ROOT / "data" / "instances"
SOURCE_DIRS = {
    "HennWaescherUniform": [
        ("Instances_uniform", "Instances_Largest_Gap"),
        ("Instances_uniform", "Instances_S-Shape"),
    ],
    "HennWaescherClassBased": [
        ("Instances_class-based", "Instances_Largest_Gap"),
        ("Instances_class-based", "Instances_S-Shape"),
    ],
}

LOCAL_SOURCE_DIRS = {
    ("Instances_uniform", "Instances_Largest_Gap"): "uniform_Largest_Gap",
    ("Instances_uniform", "Instances_S-Shape"): "uniform_S-Shape",
    ("Instances_class-based", "Instances_Largest_Gap"): "class-based_Largest_Gap",
    ("Instances_class-based", "Instances_S-Shape"): "class-based_S-Shape",
}


def source_path(source: Path, parts: tuple[str, str]) -> Path:
    published_path = source.joinpath(*parts)
    if published_path.is_dir():
        return published_path

    local_path = source / LOCAL_SOURCE_DIRS[parts]
    if local_path.is_dir():
        return local_path

    raise FileNotFoundError(
        f"Henn--Waescher source directory not found: {published_path}"
    )


def is_henn_source(path: Path) -> bool:
    try:
        return all(
            source_path(path, parts).is_dir()
            for source_dirs in SOURCE_DIRS.values()
            for parts in source_dirs
        )
    except FileNotFoundError:
        return False


def find_source(instance_dir: Path, requested: Path | None = None) -> Path:
    """Locate Henn--Waescher below either a prepared or extracted archive tree."""
    if requested is not None:
        source = requested.resolve()
        if not source.is_dir():
            raise FileNotFoundError(f"Henn--Waescher source directory not found: {source}")
        if not is_henn_source(source):
            raise FileNotFoundError(
                f"No supported Henn--Waescher directory layout below {source}"
            )
        return source

    direct = instance_dir / "HennWaescher"
    candidates = [direct] if direct.is_dir() else []
    candidates.extend(
        path
        for path in instance_dir.rglob("HennWaescher")
        if path.is_dir() and path != direct
    )
    valid = [path for path in candidates if is_henn_source(path)]
    if len(valid) == 1:
        return valid[0]
    if not valid:
        raise FileNotFoundError(
            "Could not find the Henn--Waescher source tree below "
            f"{instance_dir}. Extract the published archive there or pass "
            "--source PATH."
        )
    raise ValueError(
        "Multiple Henn--Waescher source trees found; select one with "
        f"--source PATH: {', '.join(str(path) for path in valid)}"
    )


def prepare(
    instance_dir: Path,
    source: Path,
    target_name: str,
    source_dirs: list[tuple[str, str]],
) -> None:
    sources = [source_path(source, parts) for parts in source_dirs]
    files = [path for directory in sources for path in directory.rglob("*.txt")]

    names = [path.name for path in files]
    if len(files) != 2880 or len(set(names)) != 2880:
        raise ValueError(
            f"{target_name}: expected 2,880 files with unique names, found "
            f"{len(files)} files and {len(set(names))} names"
        )

    target = instance_dir / target_name
    target.mkdir(parents=True, exist_ok=True)
    for source in files:
        copy2(source, target / source.name)

    actual = {path.name for path in target.glob("*.txt")}
    expected = set(names)
    if actual != expected:
        raise ValueError(f"{target_name} contains files outside the prepared set")

    print(f"{target_name}: {len(actual)} files")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Prepare the published Henn--Waescher benchmark files."
    )
    parser.add_argument(
        "--source",
        type=Path,
        help=(
            "HennWaescher source directory. By default it is located "
            "recursively below data/instances, including the archive's "
            "upload/instances/HennWaescher layout."
        ),
    )
    parser.add_argument(
        "--target-root",
        type=Path,
        default=INSTANCE_DIR,
        help="Output root for the two prepared directories (default: data/instances).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    source = find_source(INSTANCE_DIR, args.source)
    print(f"Henn--Waescher source: {source}")
    for target_name, source_dirs in SOURCE_DIRS.items():
        prepare(args.target_root, source, target_name, source_dirs)


if __name__ == "__main__":
    main()
