from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any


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
