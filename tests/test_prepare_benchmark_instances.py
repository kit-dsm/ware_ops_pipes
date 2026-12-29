from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.generate_muter_oencan_wg import convert
from scripts.prepare_henn_waescher import (
    INCOMPLETE, SOURCE_DIRS, find_source, prepare, source_path,
)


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


def test_incomplete_henn_instance_is_completed_or_left_out(tmp_path: Path) -> None:
    source = make_flat_henn_source(tmp_path / "archive")
    names = [INCOMPLETE, *(f"{i}.txt" for i in range(2879))]
    for name in names:
        (source / "uniform_Largest_Gap" / name).write_bytes(b"EOF\n")
    header = b"NUM_AISLES : 2\nNUM_CELLS : 45\n"
    (source / "uniform_Largest_Gap" / INCOMPLETE).write_bytes(
        header + b"ARTICLE_SECTION\nNUM_ARTICLES : 2\nID 0 WEIGHT 1\n")
    # Aisles 2 and 3 are the left and the right side of aisle 1, so 3/44 is 2/44 again.
    original = tmp_path / "original.txt"
    original.write_text("Order 0\tnumber of articles 2\n0\tAisle 2\tLocation 44\n1\tAisle 1\tLocation 0\n"
                        "Order 1\tnumber of articles 1\n0\tAisle 3\tLocation 44\n")
    directories = SOURCE_DIRS["HennWaescherUniform"]

    prepare(tmp_path / "with", source, "HennWaescherUniform", directories, original)
    completed = (tmp_path / "with" / "HennWaescherUniform" / INCOMPLETE).read_bytes()
    assert completed == header + b"""ARTICLE_SECTION
NUM_ARTICLES : 2
ID 0 WEIGHT 1
ID 1 WEIGHT 1
SKU_SECTION
NUM_SKUS : 2
ID 1 AISLE 0 CELL 44 QUANTITY 1 LEFT_RIGHT_HAND_SIDE right
ID 0 AISLE 1 CELL 0 QUANTITY 1 LEFT_RIGHT_HAND_SIDE left
ORDER_SECTION
NUM_ORDERS : 2
NUM_ARTICLES_IN_ORDER : 2
ID 0 QUANTITY 1
ID 1 QUANTITY 1
NUM_ARTICLES_IN_ORDER : 1
ID 0 QUANTITY 1
EOF"""

    prepare(tmp_path / "without", source, "HennWaescherUniform", directories)
    prepared = {path.name for path in (tmp_path / "without" / "HennWaescherUniform").iterdir()}
    assert prepared == set(names) - {INCOMPLETE}
