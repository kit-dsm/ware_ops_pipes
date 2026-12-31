import os
import hashlib
import json
import time
from pathlib import Path

import luigi
import pandas as pd
from cls_luigi.inhabitation_task import ClsParameter


from ware_ops_algos.algorithms.algorithm_interfaces import RoutingSolution, ItemAssignmentSolution, \
    BatchObject
from ware_ops_algos.algorithms import Batching, Routing, \
    BatchingSolution, ItemAssignment, RatliffRosenthalRoutingNF, RoutingBatchingAssigning, build_jobs, PriorityScheduler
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
            "gen_tour": self.pipeline_params.gen_tour,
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
            # Only the path of a tour needs it, and it takes much space in the file.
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

        batches = [
            BatchObject(batch_id=number, orders=[order])
            for number, order in enumerate(ia_sol.warehouse_orders)
        ]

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
        batching_sol: BatchingSolution = batcher.solve(ia_sol.warehouse_orders)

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

        dump_pickle(
            self.output()["routing_sol"].path,
            router.solve_batches(batching_sol.batches),
        )


class CombinedIAR(AbstractPickerRouting):
    abstract = True

    def requires(self):
        return {
            "instance": self.instance()
        }

    def run(self):
        orders_domain: OrdersDomain = load_pickle(self.input()["instance"]["orders"].path)
        router: RatliffRosenthalRoutingNF = self._get_inited_router()
        # Every order takes its goods from the stock, so that the next ones see only what is left.
        dump_pickle(self.output()["routing_sol"].path, router.solve_orders(orders_domain.orders))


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

        router = self._get_inited_router()
        routing_sol: RoutingSolution = router.solve(ia_sol.warehouse_orders)
        dump_pickle(self.output()["routing_sol"].path, routing_sol)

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
        routing_sol: RoutingSolution = self._load_routing_solution()

        jobs = build_jobs(routing_sol.routes)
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

    def _load_routing_solution(self) -> RoutingSolution:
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

                parameters = layout.layout_parameters
                features = {
                    "n_orders": len(orders.orders),
                    "n_pick_locations": getattr(parameters, "n_pick_locations", None),
                    "n_aisles": getattr(parameters, "n_aisles", None),
                    "n_blocks": getattr(parameters, "n_blocks", None),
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
    def _compute_tour_summary(routing_sol: RoutingSolution) -> dict:
        """The distance of each tour, and the time for each of them or for all together."""
        distances = [float(route.distance) for route in routing_sol.routes]
        summary = {
            "tour_distances": {
                f"tour_{number}_distance": distance for number, distance in enumerate(distances)
            },
            "total_distance": float(sum(distances)),
        }
        if routing_sol.execution_times:
            summary["time_per_tour"] = {
                f"tour_{number}_time": seconds
                for number, seconds in enumerate(routing_sol.execution_times)
            }
        else:
            summary["execution_time"] = routing_sol.execution_time
        return summary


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

        summary["tours_summary"] = self._compute_tour_summary(routing_entry["solution"])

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

            for order_id in job.order_ids:
                order = order_by_id.get(order_id)
                if order is None:
                    continue
                if order.due_date is None:
                    continue

                lateness = sj.end_time - order.due_date

                records.append({
                    "order_id": order_id,
                    "job_id": job.job_id,
                    "resource_id": sj.resource_id,
                    "arrival_time": order.order_date,
                    "release_time": job.release_time,
                    "start_time": sj.start_time,
                    "completion_time": sj.end_time,
                    "due_date": order.due_date,
                    "processing_time": sj.processing_time,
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
                "resource_id": sj.resource_id,
                "release_time": job.release_time,
                "start_time": sj.start_time,
                "end_time": sj.end_time,
                "processing_time": sj.processing_time,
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
            summary["tours_summary"] = self._compute_tour_summary(routing_entry["solution"])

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

        # A tour starts with its setup, and the picker leaves the start point after it.
        resources = load_pickle(self.input()["instance"]["resources"].path)
        setup = df_jobs["resource_id"].map(
            {resource.resource_id: resource.tour_setup_time for resource in resources.resources}
        )
        summary["makespan"] = float(df_jobs["end_time"].max() - (df_jobs["start_time"] - setup).min())
        summary["total_time"] = float((df_jobs["processing_time"] + setup).sum())

        picker_util = (
            df_jobs.groupby("resource_id")["processing_time"]
            .sum()
            .to_dict()
        )
        summary["picker_processing_time"] = {
            str(k): float(v) for k, v in picker_util.items()
        }

        dump_json(self.output()["summary"].path, summary)
