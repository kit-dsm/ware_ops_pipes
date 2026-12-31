from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

import networkx as nx
import numpy as np
import pandas as pd
from ware_ops_algos.domain_models import (
    LayoutData, LayoutNetwork, LayoutParameters, LayoutType, generate_from_arcs,
)


class DataLoader(ABC):
    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)

    @abstractmethod
    def load(self, *args, **kwargs) -> Any:
        pass

    def _load_text(self, filename: str | Path, encoding: str = "utf-8") -> list[str]:
        path = Path(filename)
        if not path.is_absolute():
            path = self.data_dir / path
        with path.open("r", encoding=encoding) as file:
            return [line.strip() for line in file if line.strip()]

    @staticmethod
    def _check_graph(name: str, header: dict, vertices: dict, shortest_paths: dict) -> None:
        """The arrival depot is the last vertex, and the file has the distance of every pair."""
        n_vertices = header["ArrivalDepot"] + 1
        for what, expected, found in (
            ("vertices", n_vertices, len(vertices)),
            ("distances", n_vertices**2, len(shortest_paths)),
        ):
            if found != expected:
                raise ValueError(f"{name} is incomplete: {found} of {expected} {what}")

    @staticmethod
    def _layout_from_vertices(parsed: dict[str, Any]) -> LayoutData:
        """The layout of the files that list the vertices, the arcs and all distances.

        They describe two blocks. They do not state the distances between the aisles and the locations.
        """
        header, vertices = parsed["header"], parsed["vertices_coords"]
        graph = generate_from_arcs(vertices, parsed["arcs"])
        cross_aisles = {y for _, y, kind in vertices.values() if kind == "intersection"}
        parameters = LayoutParameters(
            n_aisles=len({x for x, _, kind in vertices.values() if kind in ("intersection", "pick_node")}),
            n_blocks=2,
            front_cross_aisle=min(cross_aisles),
            rear_cross_aisle=max(cross_aisles),
        )
        network = LayoutNetwork(
            graph=graph,
            start_node=vertices[header["DepartingDepot"]][:2],
            end_node=vertices[header["ArrivalDepot"]][:2],
            distance_matrix=distance_matrix_from_shortest_paths(graph, vertices, parsed["shortest_paths"]),
        )
        return LayoutData(LayoutType.CONVENTIONAL, network, parameters)


def distance_matrix_from_shortest_paths(graph: nx.Graph, vertices: dict, shortest_paths: dict) -> pd.DataFrame:
    """The distances that a file states, `{(vertex, vertex): distance}`, for the nodes of the graph."""
    nodes = sorted(graph)
    index = {node: i for i, node in enumerate(nodes)}
    row = {vertex: index[x, y] for vertex, (x, y, _) in vertices.items()}
    distances = np.zeros((len(nodes), len(nodes)))
    for (start, end), distance in shortest_paths.items():
        distances[row[start], row[end]] = distance
    np.fill_diagonal(distances, 0)
    return pd.DataFrame(distances, index=nodes, columns=nodes)
