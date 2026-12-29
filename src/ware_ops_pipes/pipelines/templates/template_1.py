import os
import hashlib
import json
import time
from pathlib import Path

import luigi
import pandas as pd
from cls_luigi.inhabitation_task import ClsParameter


from ware_ops_algos.algorithms.algorithm_interfaces import CombinedRoutingSolution, RoutingSolution, ItemAssignmentSolution, \
    BatchObject
from ware_ops_algos.algorithms import Batching, Routing, \
    BatchingSolution, ItemAssignment, RoutingBatchingAssigning, build_jobs, PriorityScheduler
from ware_ops_algos.domain_models import OrdersDomain, Resources, LayoutData, Articles, StorageLocations
from ware_ops_algos.domain_models.base_domain import BaseWarehouseDomain
from ware_ops_pipes.pipelines import BaseComponent
from ware_ops_pipes.pipelines.io_helpers import dump_pickle, load_pickle, load_json, dump_json
from ware_ops_pipes.pipelines.pipeline_params import get_loader_cls
from ware_ops_pipes.synthesis.pipeline_provenance import collect_from_graph


class LayoutLoader(BaseComponent):
    abstract = False

    def _loader(self):
        if not self.pipeline_params.loader_name:
            raise ValueError("Pipeline parameter 'loader_name' is not set.")

        if not self.pipeline_params.instances_dir:
            raise ValueError("Pipeline parameter 'instances_dir' is not set.")

        loader_cls = get_loader_cls(self.pipeline_params.loader_name)

        return loader_cls(
            instances_dir=Path(self.pipeline_params.instances_dir),
            **self.pipeline_params.loader_kwargs()
        )

    def _layout_key(self) -> str:
        loader = self._loader()
        parsed = loader.parse_instance(Path(self.pipeline_params.instance_path))

        payload = {
            "loader": self.pipeline_params.loader_name,
            "loader_kwargs": self.pipeline_params.loader_kwargs(),
            "layout_signature": loader.layout_signature(parsed),
        }

        raw = json.dumps(payload, sort_keys=True, default=str)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]

    def output(self):
        if not self.pipeline_params.data_cache_folder:
            raise ValueError("Pipeline parameter 'data_cache_folder' is not set.")

        return {
            "layout": luigi.LocalTarget(
                os.path.join(
                    self.pipeline_params.data_cache_folder,
                    f"layout__{self._layout_key()}.pkl",
                )
            )
        }

    def run(self):
        loader = self._loader()

        t0 = time.perf_counter()
        parsed = loader.parse_instance(Path(self.pipeline_params.instance_path))
        t_parse = time.perf_counter() - t0

        t1 = time.perf_counter()
        layout = loader.build_layout(parsed)
        t_build = time.perf_counter() - t1

        if not self.pipeline_params.gen_tour:
            # layout.layout_network.graph = None
            layout.layout_network.predecessor_matrix = None

        target = self.output()["layout"]
        os.makedirs(os.path.dirname(target.path), exist_ok=True)

        tmp_path = f"{target.path}.tmp.{os.getpid()}"
        dump_pickle(tmp_path, layout)
        os.replace(tmp_path, target.path)

        dump_json(
            f"{target.path}.timing.json",
            {
                "parse_time": t_parse,
                "build_time": t_build,
                "total_time": t_parse + t_build,
            },
        )


class InstanceLoader(BaseComponent):
    abstract = False

    layout_loader = ClsParameter(tpe=LayoutLoader.return_type())

    def requires(self):
        return {
            "layout_loader": self.layout_loader(),
        }

    def _loader(self):
        loader_cls = get_loader_cls(self.pipeline_params.loader_name)

        return loader_cls(
            instances_dir=Path(self.pipeline_params.instances_dir),
            **self.pipeline_params.loader_kwargs(),
        )
    def output(self):
        return {
            "orders": self.get_luigi_local_target_with_task_id("orders.pkl"),
            "resources": self.get_luigi_local_target_with_task_id("resources.pkl"),
            "layout": self.layout_loader().output()["layout"],
            "articles": self.get_luigi_local_target_with_task_id("articles.pkl"),
            "storage": self.get_luigi_local_target_with_task_id("storage.pkl"),
            "warehouse_info": self.get_luigi_local_target_with_task_id("warehouse_info.pkl"),
        }

    def run(self):
        loader = self._loader()

        t0 = time.perf_counter()
        parsed = loader.parse_instance(Path(self.pipeline_params.instance_path))
        t_parse = time.perf_counter() - t0

        layout = load_pickle(
            self.input()["layout_loader"]["layout"].path
        )

        t1 = time.perf_counter()
        domain: BaseWarehouseDomain = loader.build_domain_with_layout(
            parsed,
            layout,
        )
        t_build = time.perf_counter() - t1

        self._dump("orders", domain.orders)
        self._dump("resources", domain.resources)
        self._dump("articles", domain.articles)
        self._dump("storage", domain.storage)
        self._dump("warehouse_info", domain.warehouse_info)

        orders_target = self.output()["orders"]
        dump_json(
            f"{orders_target.path}.timing.json",
            {
                "parse_time": t_parse,
                "build_time": t_build,
                "total_time": t_parse + t_build,
            },
        )

    def _dump(self, key: str, obj) -> None:
        target = self.output()[key]
        os.makedirs(os.path.dirname(target.path), exist_ok=True)
        dump_pickle(target.path, obj)


class AbstractItemAssignment(BaseComponent):
    abstract = True
    instance = ClsParameter(tpe=InstanceLoader.return_type())

    def get_inited_item_assigner(self) -> ItemAssignment:
        ...

    def requires(self):
        return {
            "instance": self.instance(),
        }

    def output(self):
        return {
            "item_assignment_sol": self.get_luigi_local_target_with_task_id(
                "item_assignment_sol.pkl"
            )
        }

    def run(self):
        orders_domain = load_pickle(self.input()["instance"]["orders"].path)
        selector = self.get_inited_item_assigner()

        ia_sol = selector.solve(orders_domain.orders)
        orders_domain.orders = ia_sol.resolved_orders
        dump_pickle(self.output()["item_assignment_sol"].path, ia_sol)


class AbstractBatching(BaseComponent):
    abstract = True
    instance = ClsParameter(tpe=InstanceLoader.return_type())
    item_assignment_sol = ClsParameter(tpe=AbstractItemAssignment.return_type())

    def requires(self):
        return {
            "instance": self.instance(),
            "item_assignment_sol": self.item_assignment_sol()
        }

    def output(self):
        return {
            "batching_sol": self.get_luigi_local_target_with_task_id(
                "batching_sol.pkl"
            )
        }


class SingleOrderBatching(AbstractBatching):
    abstract = False

    def run(self):
        ia_sol: ItemAssignmentSolution = load_pickle(
            self.input()["item_assignment_sol"]["item_assignment_sol"].path
        )

        resolved_orders = ia_sol.resolved_orders

        batches = []
        for order in resolved_orders:
            batch = BatchObject(batch_id=0, orders=[order])
            batches.append(batch)

        batching_solution = BatchingSolution(batches=batches)
        batching_solution.execution_time = 0
        batching_solution.algo_name = "RawInput"

        dump_pickle(
            self.output()["batching_sol"].path,
            batching_solution,
        )


class MultiOrderBatching(AbstractBatching):
    abstract = True

    def get_inited_batcher(self) -> Batching:
        ...

    def run(self):
        batcher: Batching = self.get_inited_batcher()

        ia_sol: ItemAssignmentSolution = load_pickle(
            self.input()["item_assignment_sol"]["item_assignment_sol"].path
        )
        resolved_orders = ia_sol.resolved_orders

        batching_sol: BatchingSolution = batcher.solve(resolved_orders)

        if batcher.__class__.__name__ in [
            "SeedBatching",
            "ClarkAndWrightBatching",
            "LocalSearchBatching",
        ]:
            batching_algo_name = batcher.algo_name
        else:
            batching_algo_name = batcher.__class__.__name__

        batching_sol.algo_name = batching_algo_name

        dump_pickle(
            self.output()["batching_sol"].path,
            batching_sol,
        )


class AbstractPickerRouting(BaseComponent):
    abstract = True
    instance = ClsParameter(tpe=InstanceLoader.return_type())

    def requires(self):
        return {
            "instance": self.instance(),
        }

    def output(self):
        return {
            "routing_sol": self.get_luigi_local_target_with_task_id(
                "routing_sol.pkl")
        }

    def _get_inited_router(self, start_node: tuple[float, float] | None = None) -> Routing:
        ...

    def _load_resources(self) -> Resources:
        return load_pickle(self.input()["instance"]["resources"].path)

    def _load_storage(self) -> StorageLocations:
        return load_pickle(self.input()["instance"]["storage"].path)

    def _load_layout(self) -> LayoutData:
        return load_pickle(self.input()["instance"]["layout"].path)

    def _load_articles(self) -> Articles:
        return load_pickle(self.input()["instance"]["articles"].path)


class PickerRouting(AbstractPickerRouting):
    abstract = True
    batching_sol = ClsParameter(tpe=AbstractBatching.return_type())

    def requires(self):
        return {
            "instance": self.instance(),
            "batching_sol": self.batching_sol(),
        }

    def run(self):
        router: Routing = self._get_inited_router()

        batching_sol: BatchingSolution = load_pickle(
            self.input()["batching_sol"]["batching_sol"].path
        )

        routing_sols = []

        for i, batch in enumerate(batching_sol.batches):
            routing_solution = router.solve(batch.pick_positions)
            routing_solution.route.batch = batch
            routing_sols.append(routing_solution)
            router.reset_parameters()

        dump_pickle(
            self.output()["routing_sol"].path,
            routing_sols,
        )


class CombinedIAR(AbstractPickerRouting):
    abstract = True

    def requires(self):
        return {
            "instance": self.instance()
        }

    def run(self):
        orders_domain: OrdersDomain = load_pickle(self.input()["instance"]["orders"].path)
        orders = orders_domain.orders
        router: Routing = self._get_inited_router()
        # Every order takes its goods from the stock, so that the next ones see only what is left.
        stock = router.storage_locations.copy(
            position.article_id for order in orders for position in order.order_positions)
        router.storage_locations = stock
        routing_sols = []
        for order in orders:
            routing_solution = router.solve(list(order.order_positions))
            # The router knows only the order positions, and these have no dates.
            picked_order, = routing_solution.route.batch.orders
            picked_order.order_date = order.order_date
            picked_order.due_date = order.due_date
            stock.take(picked_order.pick_positions)
            routing_sols.append(routing_solution)

            router.reset_parameters()

        dump_pickle(self.output()["routing_sol"].path, routing_sols)


class CombinedBR(AbstractPickerRouting):
    abstract = True
    item_assignment_sol = ClsParameter(tpe=AbstractItemAssignment.return_type())

    def requires(self):
        return {
            "instance": self.instance(),
            "item_assignment_sol": self.item_assignment_sol()
        }

    def output(self):
        return {
            "routing_sol": self.get_luigi_local_target_with_task_id(
                "routing_sol.pkl")
        }

    def run(self):
        ia_sol: ItemAssignmentSolution = load_pickle(self.input()["item_assignment_sol"]["item_assignment_sol"].path)
        resolved_orders = ia_sol.resolved_orders

        router = self._get_inited_router()
        combined_solution: CombinedRoutingSolution = router.solve(resolved_orders)
        dump_pickle(self.output()["routing_sol"].path, combined_solution)

    def _get_inited_router(self, start_node: tuple[float, float] | None = None) -> RoutingBatchingAssigning:
        ...


class AbstractScheduling(BaseComponent):
    abstract = True
    routing_sol = ClsParameter(tpe=AbstractPickerRouting.return_type())
    instance = ClsParameter(tpe=InstanceLoader.return_type())

    def requires(self):
        return {
            "routing_sol": self.routing_sol(),
            "instance": self.instance(),
        }

    def output(self):
        return {
            "scheduling_sol": self.get_luigi_local_target_with_task_id(
                "scheduling_sol.pkl"
            )
        }

    def run(self):
        routing_solutions = load_pickle(
            self.input()["routing_sol"]["routing_sol"].path
        )
        resources = self._load_resources()

        if isinstance(routing_solutions, CombinedRoutingSolution):
            routes = routing_solutions.routes
        else:
            routes = [routing_solution.route for routing_solution in routing_solutions]

        jobs = build_jobs(routes, resources)
        scheduler = self._get_inited_scheduler()
        scheduling_solution = scheduler.solve(jobs)
        scheduler_algo_name = scheduler.__class__.__name__

        scheduling_solution.algo_name = scheduler_algo_name

        dump_pickle(
            self.output()["scheduling_sol"].path,
            scheduling_solution,
        )

    def _get_inited_scheduler(self) -> PriorityScheduler:
        ...

    def _load_resources(self) -> Resources:
        return load_pickle(self.input()["instance"]["resources"].path)

    def _load_orders(self) -> OrdersDomain:
        return load_pickle(self.input()["instance"]["orders"].path)

    def _load_routing_solution(self):
        return load_pickle(self.input()["routing_sol"]["routing_sol"].path)


class AbstractResultAggregation(BaseComponent):
    abstract = True

    def output(self):
        return {
            "summary": self.get_luigi_local_target_with_task_id(
                "summary.json"
            )
        }

    def _collect(self) -> dict[str, dict]:
        """Walk own task graph and collect all stage solutions + metadata."""
        return collect_from_graph(self)

    def _build_provenance_summary(self, summary: dict) -> dict[str, dict]:
        """Populate summary with instance info and provenance. Returns collected stages."""
        collected = self._collect()

        summary["instance_name"] = self.pipeline_params.instance_name
        summary["instance_set"] = self.pipeline_params.instance_set_name

        # Write provenance as a flat list (for serialisation) and per-stage keys
        provenance_list = []
        for stage_name in [
            "item_assignment", "batching", "routing",
            "assignment", "scheduling"
        ]:
            if stage_name in collected:
                entry = collected[stage_name]
                provenance_list.append({
                    "stage": stage_name,
                    "algo": entry["algo"],
                    "time": entry["time"],
                    "task_class": entry["task_class"],
                    "task_module": entry.get("task_module", ""),
                })
                summary[f"{stage_name}_algo"] = entry["algo"]
                summary[f"{stage_name}_time"] = entry["time"]

        summary["provenance"] = provenance_list

        # Log instance features from the cached domain objects so downstream
        # analysis can group by instance characteristics without reloading.
        # The InstanceLoader may be a direct dependency (DueDate aggregation)
        # or a grandchild (Distance aggregation), so we walk the full graph.
        try:
            instance_task = self._find_instance_task(self)
            if instance_task is not None:
                orders = load_pickle(instance_task.output()["orders"].path)
                resources = load_pickle(instance_task.output()["resources"].path)
                storage = load_pickle(instance_task.output()["storage"].path)
                layout = load_pickle(instance_task.output()["layout"].path)

                gd = getattr(layout, "graph_data", None)
                features = {
                    "n_orders": len(orders.orders),
                    "n_pick_locations": getattr(gd, "n_pick_locations", None),
                    "n_aisles": getattr(gd, "n_aisles", None),
                    "n_blocks": getattr(gd, "n_blocks", None),
                    "n_resources": len(resources.resources),
                    "storage_type": getattr(storage, "get_type_value", lambda: None)(),
                }
                total_lines = 0
                for order in orders.orders:
                    total_lines += len(order.order_positions) if hasattr(order, "order_positions") else 0
                features["n_order_lines"] = total_lines
                summary["instance_features"] = features

                # Loader timing: read sidecar JSONs written by LayoutLoader.run()
                # and InstanceLoader.run().  Absent sidecar means the task was
                # skipped by Luigi (cache hit) — report zero time.
                loader_timing: dict[str, float | bool] = {}
                for kind, task in (
                    ("layout", instance_task.requires().get("layout_loader")),
                    ("instance", instance_task),
                ):
                    if task is None:
                        continue
                    out = task.output()
                    if kind == "layout":
                        timing_path = f"{out['layout'].path}.timing.json"
                    else:
                        timing_path = f"{out['orders'].path}.timing.json"
                    try:
                        timing = load_json(timing_path)
                        loader_timing[f"{kind}_parse_time"] = timing.get("parse_time", 0.0)
                        loader_timing[f"{kind}_build_time"] = timing.get("build_time", 0.0)
                        loader_timing[f"{kind}_load_time"] = timing.get("total_time", 0.0)
                        loader_timing[f"{kind}_cache_hit"] = False
                    except Exception:
                        loader_timing[f"{kind}_parse_time"] = 0.0
                        loader_timing[f"{kind}_build_time"] = 0.0
                        loader_timing[f"{kind}_load_time"] = 0.0
                        loader_timing[f"{kind}_cache_hit"] = True
                if loader_timing:
                    summary["loader_timing"] = loader_timing
        except Exception:
            pass

        return collected

    @staticmethod
    def _find_instance_task(task=None, visited=None):
        """Recursively walk the task graph to find the InstanceLoader task
        (any task with an 'orders' output).  Returns None if not found."""
        from luigi.task import flatten as _flatten
        if task is None:
            return None
        if visited is None:
            visited = set()
        tid = id(task)
        if tid in visited:
            return None
        visited.add(tid)

        if hasattr(task, "output"):
            try:
                outputs = task.output()
                if isinstance(outputs, dict) and "orders" in outputs:
                    return task
            except Exception:
                pass

        for dep in _flatten(task.requires()):
            result = AbstractResultAggregation._find_instance_task(dep, visited)
            if result is not None:
                return result
        return None

    @staticmethod
    def _compute_tour_summary_from_list(routing_sols: list[RoutingSolution]) -> dict:
        """Build tour distance summary from a list of RoutingSolution."""
        tour_distances = {}
        routing_times = {}
        total_distance = 0

        for tour_id, sol in enumerate(routing_sols):
            routing_times[f"tour_{tour_id}_time"] = sol.execution_time
            distance = float(sol.route.distance)
            tour_distances[f"tour_{tour_id}_distance"] = distance
            total_distance += distance

        return {
            "tour_distances": tour_distances,
            "total_distance": float(total_distance),
            "time_per_tour": routing_times,
        }

    @staticmethod
    def _compute_tour_summary_from_combined(combined_sol: CombinedRoutingSolution) -> dict:
        """Build tour distance summary from a CombinedRoutingSolution."""
        tour_distances = {}
        total_distance = 0
        for tour_id, sol in enumerate(combined_sol.routes):
            distance = float(sol.distance)
            tour_distances[f"tour_{tour_id}_distance"] = distance
            total_distance += distance

        return {
            "tour_distances": tour_distances,
            "total_distance": float(total_distance),
            "execution_time": combined_sol.execution_time,
        }


class ResultAggregationDistance(AbstractResultAggregation):
    abstract = False
    routing_sol = ClsParameter(tpe=AbstractPickerRouting.return_type())

    def requires(self):
        return {
            "routing_sol": self.routing_sol(),
        }

    def run(self):
        summary: dict = {}
        collected = self._build_provenance_summary(summary)

        routing_entry = collected.get("routing")
        if routing_entry is None:
            raise ValueError("No routing solution found in the task graph.")

        sol = routing_entry["solution"]

        if isinstance(sol, list):
            summary["tours_summary"] = self._compute_tour_summary_from_list(sol)
        elif isinstance(sol, CombinedRoutingSolution):
            summary["tours_summary"] = self._compute_tour_summary_from_combined(sol)

        dump_json(self.output()["summary"].path, summary)


class ResultAggregationDueDate(AbstractResultAggregation):
    abstract = False
    scheduling_sol = ClsParameter(tpe=AbstractScheduling.return_type())
    instance = ClsParameter(tpe=InstanceLoader.return_type())

    def requires(self):
        return {
            "scheduling_sol": self.scheduling_sol(),
            "instance": self.instance(),
        }

    def _evaluate_due_dates(self, scheduled_jobs, orders: OrdersDomain) -> pd.DataFrame:
        order_by_id = {o.order_id: o for o in orders.orders}
        records = []

        for sj in scheduled_jobs:
            job = sj.job

            for order_number in job.order_numbers:
                order = order_by_id.get(order_number)
                if order is None:
                    continue
                if order.due_date is None:
                    continue

                lateness = sj.end_time - order.due_date

                records.append({
                    "order_number": order_number,
                    "job_id": job.job_id,
                    "picker_id": sj.picker_id,
                    "arrival_time": order.order_date,
                    "release_time": job.release_time,
                    "start_time": sj.start_time,
                    "completion_time": sj.end_time,
                    "due_date": order.due_date,
                    "processing_time": job.processing_time,
                    "distance": job.distance,
                    "n_picks": job.n_picks,
                    "lateness": lateness,
                    "tardiness": max(0.0, lateness),
                    "on_time": sj.end_time <= order.due_date,
                })

        return pd.DataFrame(records)

    @staticmethod
    def _scheduled_jobs_to_frame(scheduled_jobs) -> pd.DataFrame:
        records = []

        for sj in scheduled_jobs:
            job = sj.job

            records.append({
                "job_id": job.job_id,
                "picker_id": sj.picker_id,
                "release_time": job.release_time,
                "start_time": sj.start_time,
                "end_time": sj.end_time,
                "processing_time": job.processing_time,
                "due_date": job.due_date,
                "lateness": sj.lateness,
                "tardiness": sj.tardiness,
                "on_time": sj.is_on_time,
                "distance": job.distance,
                "n_picks": job.n_picks,
            })

        return pd.DataFrame(records)

    def run(self):
        summary: dict = {}
        collected = self._build_provenance_summary(summary)

        # --- Routing distances from graph ---
        routing_entry = collected.get("routing")
        if routing_entry is not None:
            sol = routing_entry["solution"]
            if isinstance(sol, list):
                summary["tours_summary"] = self._compute_tour_summary_from_list(sol)
            elif isinstance(sol, CombinedRoutingSolution):
                summary["tours_summary"] = self._compute_tour_summary_from_combined(sol)

        # --- Scheduling / due-date ranking ---
        scheduling_entry = collected.get("scheduling")
        if scheduling_entry is None:
            raise ValueError("No scheduling solution found in the task graph.")

        scheduling_sol = scheduling_entry["solution"]
        scheduled_jobs = scheduling_sol.jobs

        orders: OrdersDomain = load_pickle(
            self.input()["instance"]["orders"].path
        )

        due_eval = self._evaluate_due_dates(scheduled_jobs, orders)

        if due_eval.empty:
            summary["makespan"] = 0.0
            summary["on_time_rate"] = 0.0
            summary["avg_lateness"] = 0.0
            summary["avg_tardiness"] = 0.0
            summary["max_lateness"] = 0.0
            summary["max_tardiness"] = 0.0
            dump_json(self.output()["summary"].path, summary)
            return

        summary["on_time_rate"] = float(due_eval["on_time"].mean() * 100.0)
        summary["avg_lateness"] = float(due_eval["lateness"].mean())
        summary["avg_tardiness"] = float(due_eval["tardiness"].mean())
        summary["max_lateness"] = float(due_eval["lateness"].max())
        summary["max_tardiness"] = float(due_eval["tardiness"].max())

        df_jobs = self._scheduled_jobs_to_frame(scheduled_jobs)

        summary["makespan"] = float(df_jobs["end_time"].max())
        resources = load_pickle(self.input()["instance"]["resources"].path)
        setup = resources.resources[0].tour_setup_time
        summary["total_time"] = float(df_jobs["processing_time"].sum() + setup * len(df_jobs))

        picker_util = (
            df_jobs.groupby("picker_id")["processing_time"]
            .sum()
            .to_dict()
        )
        summary["picker_processing_time"] = {
            str(k): float(v) for k, v in picker_util.items()
        }

        dump_json(self.output()["summary"].path, summary)



if __name__ == "__main__":
    from luigi.task import flatten

    from pathlib import Path
    from ware_ops_pipes.data_loaders import HesslerIrnichLoader

    from ware_ops_pipes.synthesis.runner import PipelineRunner, collect_from_graph


    class HesslerIrnichRunner(PipelineRunner):
        """Runner for Hessler-Irnich format instances"""

        def __init__(self, instance_set_name: str, instances_dir: Path, cache_dir: Path,
                     project_root: Path, **kwargs):
            super().__init__(instance_set_name, instances_dir, cache_dir, project_root, **kwargs)
            self.loader = HesslerIrnichLoader(str(instances_dir), str(cache_dir))

        def discover_instances(self) -> list[tuple[str, list[Path]]]:
            instances = []
            for filepath in self.instances_dir.glob("*.txt"):
                if filepath.is_file():
                    instances.append((filepath.stem, [filepath]))
            return instances

        def load_domain(self, instance_name: str, file_paths: list[Path]) -> BaseWarehouseDomain:
            return self.loader.load(file_paths[0].name, use_cache=True)

    def print_tree(task, indent='', last=True):
        name = task.__class__.__name__
        result = '\n' + indent
        if last:
            result += '└─--'
            indent += '    '
        else:
            result += '|---'
            indent += '|   '
        result += '[{0}]'.format(name)
        children = flatten(task.requires())
        for index, child in enumerate(children):
            result += print_tree(child, indent, (index + 1) == len(children))
        return result

    PROJECT_ROOT = Path(__file__).parent.parent
    DATA_DIR = PROJECT_ROOT / "data"

    instances_base = DATA_DIR / "instances"
    cache_base = DATA_DIR / "instances" / "caches"

    instance_set = "SPRP"  # SPRP-SS

    runner = HesslerIrnichRunner(instance_set, instances_base / instance_set,
                                 cache_base / instance_set, PROJECT_ROOT, verbose=True)

    runner.run_all()
