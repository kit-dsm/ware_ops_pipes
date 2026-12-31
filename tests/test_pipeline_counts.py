"""The experiments of each benchmark set run a fixed number of pipelines."""

from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path

from ware_ops_algos.domain_models import load_and_flatten_data_card

from ware_ops_pipes.data_loaders import FoodmartLoader, HesslerIrnichLoader, IBRSPLoader
from ware_ops_pipes.synthesis.runner import PipelineRunner

CARDS = Path(__file__).parents[1] / "data" / "data_cards"
EXACT = ["ExactSolving", "CombinedBatchingRoutingAssigning"]
# Data card, loader, the algorithms that the experiments leave out, number of pipelines.
SETS = [
    ("sprp", HesslerIrnichLoader, EXACT, 6),
    ("sprp_ss", HesslerIrnichLoader, EXACT, 31),
    ("bahceci_oencan", HesslerIrnichLoader, EXACT[:1], 67),
    ("henn_waescher", HesslerIrnichLoader, EXACT, 66),
    ("muter_oencan", HesslerIrnichLoader, EXACT, 66),
    ("foodmart", FoodmartLoader, EXACT[:1], 45),
    ("kris", IBRSPLoader, EXACT[:1], 300),
]


class CountingRunner(PipelineRunner):
    """Builds the pipelines without running them, so it needs no instance file."""

    def discover_instances(self):
        return []

    def _build_pipelines(self):
        self.n_pipelines = len(super()._build_pipelines())
        return []


def count_pipelines(folder, card, loader, excluded):
    runner = CountingRunner(card, folder, folder, load_and_flatten_data_card(CARDS / f"{card}.yaml"),
                            excluded=excluded, verbose=False, loader_cls=loader)
    runner.run_instance("none", [folder / "none.txt"])
    return runner.n_pipelines


def test_number_of_pipelines_of_every_set(tmp_path):
    # The components of a set stay loaded, so every set needs its own process.
    with ProcessPoolExecutor(max_tasks_per_child=1, mp_context=get_context("spawn")) as pool:
        counts = {card: pool.submit(count_pipelines, tmp_path, card, loader, excluded)
                  for card, loader, excluded, _ in SETS}
        found = {card: count.result() for card, count in counts.items()}
    assert found == {card: expected for card, _, _, expected in SETS}
