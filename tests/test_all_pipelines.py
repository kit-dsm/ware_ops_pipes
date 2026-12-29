"""Runs all pipelines on one small instance and checks every solution."""

import pickle
from pathlib import Path

from luigi.task import flatten
from ware_ops_algos.algorithms import check_solution
from ware_ops_algos.domain_models import load_and_flatten_data_card

from ware_ops_pipes.data_loaders import HesslerIrnichLoader
from ware_ops_pipes.synthesis.runner import PipelineRunner

CARD = Path(__file__).parents[1] / "data" / "data_cards" / "sprp_ss.yaml"
# The first two need Gurobi. The third returns only a distance, so there is no tour to check.
EXCLUDED = ["ExactSolving", "CombinedBatchingRoutingAssigning", "RatliffRosenthalNF"]
# Every article has two or three locations with 2 pieces: article, aisle, cell.
LOCATIONS = [(0, 0, 1), (0, 2, 5), (0, 3, 2), (1, 0, 4), (1, 1, 6), (2, 1, 2), (2, 3, 6),
             (3, 2, 1), (3, 0, 6), (3, 3, 4), (4, 1, 4), (4, 2, 3)]
# Order 1 needs two locations of article 0, and order 3 lists article 4 twice.
ORDERS = [[(0, 1), (2, 1)], [(0, 3), (1, 1)], [(3, 2)], [(4, 1), (1, 1), (4, 1)], [(2, 2), (3, 1)]]


def _write_instance(path):
    lines = ["TYPE : Order_batching", "PICKER_CAPACITY : 9", "NUM_AISLES : 4", "NUM_CELLS : 6",
             "DEPOT_AISLE : 0", "DEPOT_LOCATION : bottom", "DISTANCE_AISLE_TO_AISLE : 3",
             "DISTANCE_CELL_TO_CELL : 1", "DISTANCE_TOP_TO_CELL : 1", "DISTANCE_BOTTOM_TO_CELL : 1",
             "DISTANCE_TOP_OR_BOTTOM_TO_DEPOT : 0", "ARTICLE_SECTION"]
    lines += [f"ID {article} WEIGHT {1 + article % 2}" for article in range(5)] + ["SKU_SECTION"]
    lines += [f"ID {article} AISLE {aisle} CELL {cell - 1} QUANTITY 2 LEFT_RIGHT_HAND_SIDE left"
              for article, aisle, cell in LOCATIONS] + ["ORDER_SECTION"]
    for order in ORDERS:
        lines += [f"NUM_ARTICLES_IN_ORDER {len(order)}"]
        lines += [f"ID {article} QUANTITY {amount}" for article, amount in order]
    path.write_text("\n".join(lines))


def _add_schedule_data(build):
    """The files have no dates and no pick times, but the schedulers need them."""
    def build_with_schedule_data(self, parsed, layout):
        domain = build(self, parsed, layout)
        for order in domain.orders.orders:
            order.order_date, order.due_date = 5 * order.order_id, 200 - 30 * order.order_id
        picker = domain.resources.resources[0]
        picker.time_per_pick, picker.tour_setup_time = 3, 5
        return domain
    return build_with_schedule_data


class SmallRunner(PipelineRunner):
    def discover_instances(self):
        return [(path.stem, [path]) for path in self.instances_dir.glob("*.txt")]

    def _build_pipelines(self):
        """Stops before the last step, which only writes the summary and takes most of the time."""
        steps = {step.task_id: step for pipeline in super()._build_pipelines()
                 for step in flatten(pipeline.requires())
                 if set(step.output()) & {"routing_sol", "scheduling_sol"}}
        self.steps = list(steps.values())
        return self.steps


def test_all_pipelines_have_valid_solutions(tmp_path, monkeypatch):
    monkeypatch.setattr(HesslerIrnichLoader, "build_domain_with_layout",
                        _add_schedule_data(HesslerIrnichLoader.build_domain_with_layout))
    instances = tmp_path / "instances"
    instances.mkdir()
    _write_instance(instances / "small.txt")
    card = load_and_flatten_data_card(CARD)
    card.problem_class = "OBSRP"
    card.orders["features"].update(order_date=True, due_date=True)
    card.resources["features"].update(time_per_pick=True, capacities=True, dimensions_type=["weight"])

    runner = SmallRunner("small", instances, tmp_path, card, excluded=EXCLUDED, verbose=False,
                         time_limit_sec=5, loader_cls=HesslerIrnichLoader)
    runner.run_instance(*runner.discover_instances()[0])

    # 5 item assignments, 19 batchings, 6 routers, each without scheduling and with 3 schedulers
    assert len(runner.steps) == 5 * 19 * 6 * (1 + 3)
    domain = HesslerIrnichLoader(instances).load("small.txt")
    errors = {}
    for step in runner.steps:
        (kind, target), = step.output().items()
        try:
            with open(target.path, "rb") as file:
                solution = pickle.load(file)
            jobs = solution.jobs if kind == "scheduling_sol" else None
            routes = [job.job.route for job in jobs] if jobs else [part.route for part in solution]
            check_solution(domain, routes, jobs)
        except (FileNotFoundError, ValueError) as error:
            errors[Path(target.path).name] = str(error)
    assert not errors
