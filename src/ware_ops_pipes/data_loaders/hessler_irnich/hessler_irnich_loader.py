from __future__ import annotations

from collections import Counter
from dataclasses import asdict
from pathlib import Path
from typing import Any, Dict, List

from ware_ops_algos.domain_models import (
    Article,
    ArticleType,
    Articles,
    BaseWarehouseDomain,
    DimensionType,
    LayoutData,
    LayoutNetwork,
    LayoutParameters,
    LayoutType,
    Location,
    Order,
    OrderPosition,
    OrderType,
    OrdersDomain,
    PickCart,
    Resource,
    Resources,
    ResourceType,
    Stock,
    StorageLocations,
    StorageType,
    WarehouseInfo,
    WarehouseInfoType,
    generate_parallel_aisles,
)
from ware_ops_pipes.data_loaders.base import DataLoader


class HesslerIrnichLoader(DataLoader):
    def __init__(
        self,
        instances_dir: str | Path,
        cache_dir: str | Path | None = None,
        mirror_top_depot: bool = True,
    ):
        super().__init__(instances_dir)

        self.cache_dir = Path(cache_dir) if cache_dir else None
        self.mirror_top_depot = mirror_top_depot

    def pipeline_loader_kwargs(self) -> dict:
        return {
            "mirror_top_depot": self.mirror_top_depot,
        }

    def load(
        self,
        filepath: str | Path,
        use_cache: bool = False,
    ) -> BaseWarehouseDomain:
        filepath = self._resolve_path(filepath)
        parsed = self.parse_instance(filepath)
        layout = self.build_layout(parsed)

        return self.build_domain_with_layout(parsed, layout)

    def parse_instance(self, filepath: str | Path) -> Dict[str, Any]:
        filepath = self._resolve_path(filepath)
        return self._parse(str(filepath))

    def layout_signature(self, parsed: Dict[str, Any]) -> dict:
        ctx = self._layout_context(parsed)
        return {**ctx, "parameters": asdict(ctx["parameters"])}

    def build_layout(self, parsed: Dict[str, Any]) -> LayoutData:
        ctx = self._layout_context(parsed)
        graph = generate_parallel_aisles(ctx["parameters"])
        for depot in (ctx["start_node"], ctx["end_node"]):
            graph.add_edge(depot, ctx["entry"], weight=ctx["dist_to_depot"])

        return LayoutData(
            tpe=LayoutType.CONVENTIONAL,
            layout_network=LayoutNetwork(graph, ctx["start_node"], ctx["end_node"]),
            layout_parameters=ctx["parameters"],
        )

    def build_domain_with_layout(
        self,
        parsed: Dict[str, Any],
        layout: LayoutData,
    ) -> BaseWarehouseDomain:
        header = parsed["header"]
        ctx = self._layout_context(parsed)
        n_cells = ctx["parameters"].n_pick_locations

        article_list = [
            Article(article_id=article["article_id"], weight=article.get("weight"))
            for article in parsed["articles"]
        ]

        articles = Articles(
            tpe=ArticleType.STANDARD,
            articles=article_list,
        )

        storage_type = (
            StorageType.DEDICATED
            if len(parsed["articles"]) == len(parsed["skus"])
            else StorageType.SCATTERED
        )

        # The batching instances state a stock of 1 for every article, whatever the orders need.
        # The stock matters only if an article has several locations.
        ordered = Counter()
        if len({sku["article_id"] for sku in parsed["skus"]}) == len(parsed["skus"]):
            for order_positions in parsed["orders"]:
                for position in order_positions:
                    ordered[position["article_id"]] += position["amount"]

        storage = StorageLocations(
            tpe=storage_type,
            stock=[
                Stock(
                    Location((
                        sku["aisle"] + 1,
                        n_cells + 1 - sku["cell"] if ctx["mirrored"] else sku["cell"],
                    )),
                    article_id=sku["article_id"],
                    amount=max(sku["quantity"], ordered[sku["article_id"]]),
                )
                for sku in parsed["skus"]
            ],
        )

        order_list = [
            Order(
                order_id=order_id,
                order_positions=[
                    OrderPosition(
                        order_id=order_id,
                        article_id=position["article_id"],
                        amount=position["amount"],
                    )
                    for position in order_positions
                ],
            )
            for order_id, order_positions in enumerate(parsed["orders"])
        ]

        orders = OrdersDomain(
            tpe=OrderType.STANDARD,
            orders=order_list,
        )

        if "PICKER_CAPACITY" in header:
            # The capacity is a weight, but every article weighs 1. So it is also the number of items.
            if any(article.weight != 1 for article in article_list):
                raise ValueError("the loader needs articles with weight 1")
            pick_cart = PickCart([DimensionType.ITEMS], [int(header["PICKER_CAPACITY"])])
            resources_list = [Resource(resource_id=0, speed=1.0, pick_cart=pick_cart)]
        else:
            resources_list = [Resource(resource_id=0)]

        resources = Resources(
            tpe=ResourceType.HUMAN,
            resources=resources_list,
        )

        warehouse_info = WarehouseInfo(
            tpe=WarehouseInfoType.OFFLINE,
        )

        return BaseWarehouseDomain(
            problem_class=self._problem_class(parsed),
            objective="Distance",
            layout=layout,
            articles=articles,
            orders=orders,
            resources=resources,
            storage=storage,
            warehouse_info=warehouse_info,
        )

    def _build(self, parsed: Dict[str, Any]) -> BaseWarehouseDomain:
        layout = self.build_layout(parsed)
        return self.build_domain_with_layout(parsed, layout)

    def _resolve_path(self, filepath: str | Path) -> Path:
        filepath = Path(filepath)

        if not filepath.is_absolute():
            filepath = self.data_dir / filepath

        return filepath

    def _layout_context(self, parsed: Dict[str, Any]) -> dict:
        header = parsed["header"]

        n_cells = int(header["NUM_CELLS"])
        depot_location = header["DEPOT_LOCATION"].lower()

        if depot_location not in {"top", "bottom"}:
            raise ValueError(
                f"DEPOT_LOCATION must be 'top' or 'bottom', got {depot_location!r}"
            )

        # The front of a mirrored warehouse is its top.
        mirrored = depot_location == "top" and self.mirror_top_depot
        front, rear = ("TOP", "BOTTOM") if mirrored else ("BOTTOM", "TOP")
        parameters = LayoutParameters(
            n_aisles=int(header["NUM_AISLES"]),
            n_pick_locations=n_cells,
            n_blocks=1,
            dist_aisle=float(header["DISTANCE_AISLE_TO_AISLE"]),
            dist_pick_locations=float(header["DISTANCE_CELL_TO_CELL"]),
            dist_front_to_pick_location=float(header[f"DISTANCE_{front}_TO_CELL"]),
            dist_rear_to_pick_location=float(header[f"DISTANCE_{rear}_TO_CELL"]),
        )

        aisle = int(header["DEPOT_AISLE"]) + 1
        at_front = depot_location == "bottom" or mirrored
        entry_y, depot_y = (0, -1) if at_front else (n_cells + 1, n_cells + 2)

        return {
            "parameters": parameters,
            "mirrored": mirrored,
            "start_node": (aisle, depot_y),
            "end_node": (aisle - 1, depot_y),
            "entry": (aisle, entry_y),
            "dist_to_depot": float(header["DISTANCE_TOP_OR_BOTTOM_TO_DEPOT"]),
        }

    @staticmethod
    def _problem_class(parsed: Dict[str, Any]) -> str:
        instance_type = parsed["header"].get("TYPE")

        if instance_type in {
            "Single_picker_routing",
            "Single_picker_routing_with_scattered_storage",
        }:
            return "PRP"

        return "OBRP"

    def _parse(self, filepath: str) -> Dict[str, Any]:
        lines = self._load_text(filepath, encoding="windows-1252")
        self._check_complete(Path(filepath).name, lines)

        header: Dict[str, str] = {}
        articles: List[Dict[str, int]] = []
        sku_entries: List[Dict[str, Any]] = []
        order_entries: List[List[Dict[str, int]]] = []

        idx = 0

        while idx < len(lines) and not lines[idx].startswith("ARTICLE_SECTION"):
            if ":" in lines[idx]:
                key, value = lines[idx].split(":", 1)
                header[key.strip().upper()] = value.strip()
            idx += 1

        required = [
            "NUM_AISLES",
            "NUM_CELLS",
            "DEPOT_AISLE",
            "DEPOT_LOCATION",
            "DISTANCE_AISLE_TO_AISLE",
            "DISTANCE_CELL_TO_CELL",
            "DISTANCE_TOP_TO_CELL",
            "DISTANCE_BOTTOM_TO_CELL",
            "DISTANCE_TOP_OR_BOTTOM_TO_DEPOT",
        ]

        missing = [key for key in required if key not in header]

        if missing:
            raise ValueError(f"Missing required header keys: {missing}")

        idx += 1

        while idx < len(lines) and not lines[idx].startswith("SKU_SECTION"):
            if lines[idx].startswith("ID"):
                parts = lines[idx].split()

                if len(parts) == 2:
                    articles.append(
                        {
                            "article_id": int(parts[1]),
                        }
                    )
                else:
                    articles.append(
                        {
                            "article_id": int(parts[1]),
                            "weight": int(parts[3]),
                        }
                    )

            idx += 1

        idx += 1

        n_cells = int(header["NUM_CELLS"])

        while idx < len(lines) and not lines[idx].startswith("ORDER_SECTION"):
            if lines[idx].startswith("ID"):
                parts = lines[idx].split()

                sku_entries.append(
                    {
                        "article_id": int(parts[1]),
                        "aisle": int(parts[3]),
                        "cell": n_cells - int(parts[5]),
                        "quantity": int(parts[7]),
                        "side": parts[-1],
                    }
                )

            idx += 1

        idx += 1

        current_order: List[Dict[str, int]] = []

        while idx < len(lines):
            line = lines[idx]

            if line.startswith("NUM_ARTICLES_IN_ORDER"):
                if current_order:
                    order_entries.append(current_order)
                    current_order = []

            elif line.startswith("ID"):
                parts = line.split()

                current_order.append(
                    {
                        "article_id": int(parts[1]),
                        "amount": int(parts[3]),
                    }
                )

            idx += 1

        if current_order:
            order_entries.append(current_order)

        return {
            "header": header,
            "articles": articles,
            "skus": sku_entries,
            "orders": order_entries,
        }

    @staticmethod
    def _check_complete(name: str, lines: List[str]) -> None:
        """Every file ends with EOF and states how many lines and orders follow."""
        if not lines or lines[-1] != "EOF":
            raise ValueError(f"{name} is incomplete: the last line is not EOF")

        n_orders = sum(line.startswith("NUM_ARTICLES_IN_ORDER") for line in lines)
        for i, line in enumerate(lines):
            key, _, stated = (part.strip() for part in line.partition(":"))
            if key == "NUM_ORDERS":
                found = n_orders
            elif key in {"NUM_ARTICLES", "NUM_SKUS", "NUM_ARTICLES_IN_ORDER"}:
                following = lines[i + 1:]
                found = next(n for n, entry in enumerate(following) if not entry.startswith("ID"))
            else:
                continue
            if found != int(stated):
                raise ValueError(f"{name} is incomplete: {key} is {stated}, but the file has {found}")
