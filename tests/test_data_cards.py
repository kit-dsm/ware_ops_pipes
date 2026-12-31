"""The data cards list what the loaders create."""

from dataclasses import fields
from enum import Enum

import pytest
import yaml
from test_hessler_irnich_loader import INSTANCE, SEVERAL
from test_ibrsp_loader import AISLES, _write_instance
from test_smallest_instances import ROOT, SETS, _download

from ware_ops_pipes.data_loaders import HesslerIrnichLoader, IBRSPLoader


def _plain(value):
    if isinstance(value, list):
        return [_plain(entry) for entry in value]
    return value.value if isinstance(value, Enum) else value


def _differences(card, domain):
    """The entries of the card that the objects of the loader do not have."""
    created = {
        "LayoutParameters": domain.layout.layout_parameters,
        "LayoutNetwork": domain.layout.layout_network,
        "Article": domain.articles.articles[0],
        "Order": domain.orders.orders[0],
        "OrderPosition": domain.orders.orders[0].order_positions[0],
        "Resource": domain.resources.resources[0],
        "PickCart": domain.resources.pick_cart,
        "Stock": domain.storage.stock[0],
    }

    def compare(entry):
        one = created[entry["name"]]
        known = {field.name for field in fields(one)}
        for feature in entry["features"]:
            name = feature["name"]
            value = _plain(getattr(one, name)) if name in known else None
            if value is None or "value" in feature and value != feature["value"]:
                yield f"{entry['name']}.{name}: {value}"
        for part in entry.get("objects", []):
            yield from compare(part)

    if card["problem_class"] != domain.problem_class:
        yield f"problem_class: {domain.problem_class}"
    for part, content in {"layout": domain.layout, "articles": domain.articles, "orders": domain.orders,
                          "resources": domain.resources, "storage": domain.storage}.items():
        if card[part]["type"] != _plain(content.tpe):
            yield f"{part}.type: {_plain(content.tpe)}"
        for entry in card[part]["objects"]:
            yield from compare(entry)


def _card(name):
    return yaml.safe_load((ROOT / f"data/data_cards/{name}.yaml").read_text(encoding="utf-8"))


# One instance of every set, because all instances of a set have the same data. The instances of SPRP-SS that
# are downloaded have only one location per article, so that set has its own test.
@pytest.mark.parametrize(("name", "loader", "card", "instances"),
                         [one for one in SETS if one[0] != "SPRP-SS"],
                         ids=[one[0] for one in SETS if one[0] != "SPRP-SS"])
def test_the_card_matches_the_loader(name, loader, card, instances, tmp_path):
    _download(name, instances[0], tmp_path / "instance.txt")
    assert list(_differences(_card(card), loader(tmp_path).load("instance.txt"))) == []


def test_the_card_of_scattered_storage_matches_the_loader(tmp_path):
    text = INSTANCE.format(depot="top", skus="\n".join(SEVERAL)).replace("PICKER_CAPACITY : 5\n", "")
    text = text.replace("Order_batching", "Single_picker_routing_with_scattered_storage")
    (tmp_path / "instance.txt").write_text(text)
    assert list(_differences(_card("sprp_ss"), HesslerIrnichLoader(tmp_path).load("instance.txt"))) == []


def test_the_card_of_kris_matches_the_loader(tmp_path):
    _write_instance(tmp_path / "instance.txt", AISLES)
    assert list(_differences(_card("kris"), IBRSPLoader(tmp_path).load("instance.txt"))) == []
