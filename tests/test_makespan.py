"""The makespan is the time from the start of the first tour to the end of the last one."""

import json
import pickle
from types import SimpleNamespace

import luigi
from ware_ops_algos.algorithms import SPTScheduling, build_jobs
from ware_ops_algos.algorithms.algorithm_interfaces import BatchObject, Route, WarehouseOrder
from ware_ops_algos.domain_models import Order, OrdersDomain, OrderType, Resource, Resources, ResourceType

from ware_ops_pipes.pipelines.templates.template_1 import ResultAggregationDueDate


def test_the_makespan_begins_with_the_setup_of_the_first_tour(tmp_path):
    arrivals = {1: 100, 2: 130}
    orders = OrdersDomain(tpe=OrderType.STANDARD, orders=[
        Order(order_id=number, due_date=500, order_date=arrival) for number, arrival in arrivals.items()])
    resources = Resources(tpe=ResourceType.HUMAN, resources=[
        Resource(resource_id=0, speed=1, time_per_pick=0, tour_setup_time=20),
        Resource(resource_id=1, speed=1, time_per_pick=0, tour_setup_time=5)])
    routes = [Route(distance=50, batch=BatchObject(number, [WarehouseOrder(number, order_date=arrival)]))
              for number, arrival in arrivals.items()]
    schedule = SPTScheduling(resources).solve(build_jobs(routes))

    files = {name: luigi.LocalTarget(str(tmp_path / name)) for name in ("orders", "resources", "summary")}
    for name, content in (("orders", orders), ("resources", resources)):
        with open(files[name].path, "wb") as file:
            pickle.dump(content, file)
    # Only the files of the step matter, so the steps before it are not built.
    step = SimpleNamespace(input=lambda: {"instance": files}, output=lambda: files,
                           _build_provenance_summary=lambda summary: {"scheduling": {"solution": schedule}})
    step._evaluate_due_dates = ResultAggregationDueDate._evaluate_due_dates.__get__(step)
    step._scheduled_jobs_to_frame = ResultAggregationDueDate._scheduled_jobs_to_frame
    ResultAggregationDueDate.run(step)

    summary = json.loads((tmp_path / "summary").read_text())
    # The first tour starts at 100 with its setup. The second one ends at 130 + 5 + 50.
    assert max(job.end_time for job in schedule.jobs) == 185
    assert summary["makespan"] == 85
    assert summary["total_time"] == 20 + 50 + 5 + 50
