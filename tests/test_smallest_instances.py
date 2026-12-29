"""No result on the smallest instances of the benchmark sets is better than the known optimum.

The instances are not part of this repository. They come from a fixed commit of ware_pipes_cosy.
Building the pipelines takes 40 seconds per instance, so the test calls the algorithms directly.
test_all_pipelines.py runs the pipelines.
"""

import csv
import os
from dataclasses import replace
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import pytest
from ware_ops_algos.algorithms import (
    BatchObject, ClarkAndWrightBatching, ClosestToDepotSeed, DueDateBatching, EDDScheduling, FifoBatching,
    GreedyItemAssignment, LargestGapRouting, LocalSearchBatching, LPTScheduling, MidpointRouting,
    MinDistanceSimilarity, MinMaxItemAssignment, MinMinItemAssignment, NearestNeighborItemAssignment,
    NearestNeighbourhoodRouting, OrderNrFifoBatching, RatliffRosenthalRouting, ReturnRouting,
    SeedBatching, SharedArticlesSimilarity, SinglePositionItemAssignment, SPTScheduling, SShapeRouting,
    check_solution,
)
from ware_ops_algos.algorithms.algorithm_cards import load_packaged_algo_cards
from ware_ops_algos.algorithms.batching.moves import ShiftNeighborhood, SwapNeighborhood
from ware_ops_algos.algorithms.scheduling.scheduling import build_jobs
from ware_ops_algos.domain_algo_mapper.domain_algo_mapper import DomainAlgorithmMapper
from ware_ops_algos.domain_models import load_and_flatten_data_card
from ware_ops_algos.taxonomy.taxonomy import TAXONOMY

from ware_ops_pipes.data_loaders import FoodmartLoader, HesslerIrnichLoader, IBRSPLoader

ROOT = Path(__file__).parents[1]
SOURCE = ("https://raw.githubusercontent.com/kit-dsm/ware_pipes_cosy/"
          "834ea6fdd19e6b66632e3d743064fefcd2b22445/data/instances")
# Set, loader, data card, instances. The files of KrisLargeData are too large, and no optimum is known.
SETS = [
    ("SPRP", HesslerIrnichLoader, "sprp",
     ["unit_F1_m5_C30_a3_22", "unit_F1_m5_C30_a3_3", "unit_F1_m5_C60_a3_8"]),
    ("SPRP-SS", HesslerIrnichLoader, "sprp_ss",
     ["unit_F2_m5_C60_a3_5", "unit_F2_m5_C60_a3_22", "varying_F2_m5_C60_a3_5"]),
    ("BahceciOencan", HesslerIrnichLoader, "bahceci_oencan",
     ["Pr_20_1_20_Store4_03", "Pr_20_4_05_Store2_24", "Pr_20_1_20_Store2_24"]),
    ("MuterOencan", HesslerIrnichLoader, "muter_oencan", ["20_24_9", "20_36_9"]),
    ("HennWaescherUniform", HesslerIrnichLoader, "henn_waescher", ["1l-20-30-24", "3l-20-60-39"]),
    ("HennWaescherClassBased", HesslerIrnichLoader, "henn_waescher", ["1l-20-30-24", "23s-20-60-17"]),
    ("FoodmartData", FoodmartLoader, "foodmart", ["instances_d5_ord5_MAL", "instances_d5_ord6_MAL"]),
    ("KrisSmallDataCorrected", IBRSPLoader, "kris", ["instances_8_1", "instances_70_1"]),
]
INSTANCES = [pytest.param(name, loader, card, instance, id=f"{name}-{instance}")
             for name, loader, card, instances in SETS for instance in instances]


def _download(name, instance, path):
    try:
        with urlopen(f"{SOURCE}/{name}/{instance}.txt", timeout=30) as response:
            path.write_bytes(response.read())
    except URLError as error:
        if os.environ.get("CI"):
            raise
        pytest.skip(f"no connection to the instances: {error}")


def _optimum(name, instance):
    """The proven optimum from data/reference."""
    if name == "MuterOencan":  # reference_values.csv has only MuterOencanWG with other distances
        # The files count from 0 and the table from 1.
        orders, capacity, number = instance.split("_")
        with open(ROOT / "data/reference/raw/hessler_irnich/results_Muter.csv", encoding="utf-8") as file:
            rows = [row for row in csv.reader(file, delimiter=";")
                    if row[2].endswith(f"ins_{orders}_{int(number) + 1}.txt") and row[4] == capacity
                    and row[6:8] == ["optimal", "true"]]
        value, = (row[8].replace(".", "").replace(",", ".") for row in rows)
        return float(value)
    known_as = {
        "HennWaescherUniform": ("HennWaescher", f"{instance}_u"),
        "HennWaescherClassBased": ("HennWaescher", f"{instance}_cb"),
        "FoodmartData": ("Foodmart", instance.removeprefix("instances_").removesuffix("_MAL")),
        "KrisSmallDataCorrected": ("Kris", f"{instance}_small"),
    }.get(name, (name, instance))
    with open(ROOT / "data/reference/processed/reference_values.csv", encoding="utf-8") as file:
        value, = (row["reference_value"] for row in csv.DictReader(file)
                  if (row["instance_set"], row["instance_name"]) == known_as
                  and row["reference_type"] == "optimum")
    return float(value)


# The names are those of the algorithm cards.
ASSIGNMENTS = {"GreedyIA": GreedyItemAssignment, "NNIA": NearestNeighborItemAssignment,
               "SinglePosIA": SinglePositionItemAssignment, "MinMinIA": MinMinItemAssignment,
               "MinMaxIA": MinMaxItemAssignment}
ROUTERS = {"SShape": SShapeRouting, "Return": ReturnRouting, "Midpoint": MidpointRouting,
           "LargestGap": LargestGapRouting, "NearestNeighbourhood": NearestNeighbourhoodRouting,
           "RatliffRosenthal": RatliffRosenthalRouting}
SCHEDULERS = [SPTScheduling, LPTScheduling, EDDScheduling]


def _applicable(card):
    """The names of the algorithms that the runner would use for this set."""
    data_card = load_and_flatten_data_card(ROOT / f"data/data_cards/{card}.yaml")
    cards = DomainAlgorithmMapper(TAXONOMY).filter(load_packaged_algo_cards(), data_card)
    return {card.algo_name for card in cards}


def _routing(domain, router):
    """The arguments of a router, as in the pipeline components."""
    network, parameters = domain.layout.layout_network, domain.layout.graph_data
    nodes = list(network.graph.nodes)
    aisles = {} if router is not RatliffRosenthalRouting else dict(
        n_aisles=parameters.n_aisles, n_pick_locations=parameters.n_pick_locations,
        dist_aisle=parameters.dist_aisle, dist_pick_locations=parameters.dist_pick_locations,
        dist_aisle_location=parameters.dist_bottom_to_pick_location,
        dist_start=parameters.dist_start, dist_end=parameters.dist_end)
    return dict(
        start_node=network.start_node, end_node=network.end_node,
        closest_node_to_start=network.closest_node_to_start,
        min_aisle_position=network.min_aisle_position, max_aisle_position=network.max_aisle_position,
        distance_matrix=network.distance_matrix, predecessor_matrix=network.predecessor_matrix,
        picker=domain.resources.resources, node_list=network.node_list,
        node_to_idx={node: i for i, node in enumerate(nodes)}, idx_to_node=dict(enumerate(nodes)), **aisles)


def _assigned_orders(domain, applicable):
    network = domain.layout.layout_network
    for name in ASSIGNMENTS.keys() & applicable:
        options = {
            "GreedyIA": {},
            "SinglePosIA": dict(distance_matrix=network.distance_matrix,
                                routing_class=RatliffRosenthalRouting,
                                routing_class_kwargs=_routing(domain, RatliffRosenthalRouting)),
        }.get(name, dict(distance_matrix=network.distance_matrix, start_node=network.start_node))
        orders = ASSIGNMENTS[name](domain.storage, **options).solve(domain.orders.orders).resolved_orders
        yield name, orders


def _batchings(domain, applicable):
    """Priority rules, savings, seeds and local search, with the routers of the configured components."""
    cart, articles = domain.resources.resources[0].pick_cart, domain.articles
    if cart is None:  # one order, so there is nothing to batch
        yield "one tour per order", None
        return
    network = domain.layout.layout_network
    for name, batching in {"FiFo": FifoBatching, "OrderNrFiFo": OrderNrFifoBatching,
                           "DueDate": DueDateBatching}.items():
        if name in applicable:
            yield name, batching(cart, articles)
    for name in ("SShape", "NearestNeighbourhood", "RatliffRosenthal"):
        if name in applicable:
            inner = dict(routing_class=ROUTERS[name], routing_class_kwargs=_routing(domain, ROUTERS[name]))
            yield f"ClarkAndWright {name}", ClarkAndWrightBatching(cart, articles, **inner)
            yield f"LocalSearch {name}", LocalSearchBatching(
                cart, articles, **inner, start_batching_class=OrderNrFifoBatching,
                neighborhood_classes=[SwapNeighborhood, ShiftNeighborhood], time_limit=10)
    for similarity in (MinDistanceSimilarity(network.distance_matrix), SharedArticlesSimilarity()):
        seed = ClosestToDepotSeed(network.distance_matrix, network.start_node)
        yield f"Seed {similarity.name}", SeedBatching(cart, articles, seed, similarity)


def _solutions(domain, applicable):
    """Yields the name and the tours of every combination."""
    routers = {name: ROUTERS[name](**_routing(domain, ROUTERS[name])) for name in ROUTERS.keys() & applicable}
    for assignment, orders in _assigned_orders(domain, applicable):
        for batching, algorithm in _batchings(domain, applicable):
            batches = (algorithm.solve(orders).batches if algorithm else
                       [BatchObject(number, [order]) for number, order in enumerate(orders)])
            for name, router in routers.items():
                yield (f"{assignment}, {batching}, {name}",
                       [replace(router.solve(batch.pick_positions).route, batch=batch) for batch in batches])


@pytest.mark.parametrize(("name", "loader", "card", "instance"), INSTANCES)
def test_no_result_is_better_than_the_optimum(name, loader, card, instance, tmp_path):
    _download(name, instance, tmp_path / f"{instance}.txt")
    options = {"mirror_top_depot": True} if loader is HesslerIrnichLoader else {}
    domain = loader(tmp_path, **options).load(f"{instance}.txt")
    values = {}
    for solution, routes in _solutions(domain, _applicable(card)):
        if name != "KrisSmallDataCorrected":
            check_solution(domain, routes)
            values[solution] = sum(route.distance for route in routes)
            continue
        # The optimum is the total time of all tours, if every order is on time.
        setup = domain.resources.resources[0].tour_setup_time
        for scheduler in SCHEDULERS:
            jobs = scheduler(domain.resources).solve(build_jobs(routes, domain.resources)).jobs
            check_solution(domain, routes, jobs)
            if not any(job.tardiness for job in jobs):
                values[f"{solution}, {scheduler.__name__}"] = sum(
                    job.job.processing_time + setup for job in jobs)
    optimum = _optimum(name, instance)
    assert values
    better = {solution: value for solution, value in values.items() if value < optimum * (1 - 1e-6)}
    assert not better, f"the optimum is {optimum}"
