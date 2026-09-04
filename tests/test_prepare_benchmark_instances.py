from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.generate_muter_oencan_wg import convert
from scripts.prepare_henn_waescher import find_source, source_path


def make_flat_henn_source(path: Path) -> Path:
    source = path / "upload" / "instances" / "HennWaescher"
    for name in [
        "uniform_Largest_Gap",
        "uniform_S-Shape",
        "class-based_Largest_Gap",
        "class-based_S-Shape",
    ]:
        (source / name).mkdir(parents=True)
    return source


def test_find_henn_source_in_published_archive_layout(tmp_path: Path) -> None:
    expected = make_flat_henn_source(tmp_path)

    source = find_source(tmp_path)

    assert source == expected
    assert source_path(
        source, ("Instances_uniform", "Instances_Largest_Gap")
    ) == expected / "uniform_Largest_Gap"


def test_find_henn_source_accepts_nested_directory_names(tmp_path: Path) -> None:
    source = tmp_path / "HennWaescher"
    for storage in ["Instances_uniform", "Instances_class-based"]:
        for routing in ["Instances_Largest_Gap", "Instances_S-Shape"]:
            (source / storage / routing).mkdir(parents=True)

    assert find_source(tmp_path) == source


def test_muter_conversion_preserves_non_utf8_bytes() -> None:
    original = (
        b"AUTHOR : M\xf6ter\n"
        b"DISTANCE_TOP_TO_CELL : 1\n"
        b"DISTANCE_BOTTOM_TO_CELL : 1\n"
    )

    converted = convert(original)

    assert b"M\xf6ter" in converted
    assert b"DISTANCE_TOP_TO_CELL : 1.5" in converted
    assert b"DISTANCE_BOTTOM_TO_CELL : 1.5" in converted


def test_muter_conversion_rejects_ambiguous_replacement() -> None:
    with pytest.raises(ValueError, match="exactly one occurrence"):
        convert(
            b"DISTANCE_TOP_TO_CELL : 1\n"
            b"DISTANCE_TOP_TO_CELL : 1\n"
            b"DISTANCE_BOTTOM_TO_CELL : 1\n"
        )
