from __future__ import annotations

from typing import ClassVar

from ware_ops_algos.algorithms import (
    LocalSearchBatching,
    SeedBatching,
    ClosestToDepotSeed,
    MinDistanceSimilarity, ClarkAndWrightBatching,
)
from ware_ops_algos.domain_models import Articles, LayoutData, Resources
from ware_ops_pipes.pipelines.io_helpers import load_pickle
from ware_ops_pipes.pipelines.templates.template_1 import MultiOrderBatching


class ConfiguredSeedBatching(MultiOrderBatching):
    """Abstract CLS-Luigi wrapper for configured SeedBatching variants."""

    abstract = True

    algorithm_card = None

    seed_criterion_cls: ClassVar[type | None] = None
    similarity_measure_cls: ClassVar[type | None] = None

    def get_inited_batcher(self) -> SeedBatching:
        articles: Articles = load_pickle(
            self.input()["instance"]["articles"].path
        )
        resources: Resources = load_pickle(
            self.input()["instance"]["resources"].path
        )
        layout: LayoutData = load_pickle(
            self.input()["instance"]["layout"].path
        )

        network = layout.layout_network

        seed_criterion = self._create_seed_criterion(network)
        similarity_measure = self._create_similarity_measure(network)

        return SeedBatching(
            pick_cart=resources.pick_cart,
            articles=articles,
            seed_criterion=seed_criterion,
            similarity_measure=similarity_measure,
        )

    def _create_seed_criterion(self, network):
        if self.seed_criterion_cls is None:
            raise RuntimeError(
                f"{type(self).__name__} does not define seed_criterion_cls."
            )

        if self.seed_criterion_cls is ClosestToDepotSeed:
            return self.seed_criterion_cls(
                distance_matrix=network.distance_matrix,
                start_node=network.start_node,
            )

        return self.seed_criterion_cls()

    def _create_similarity_measure(self, network):
        if self.similarity_measure_cls is None:
            raise RuntimeError(
                f"{type(self).__name__} does not define similarity_measure_cls."
            )

        if self.similarity_measure_cls is MinDistanceSimilarity:
            return self.similarity_measure_cls(
                distance_matrix=network.distance_matrix,
            )

        return self.similarity_measure_cls()


class ConfiguredLocalSearchBatching(MultiOrderBatching):
    abstract = True

    algorithm_card = None
    routing_class = None
    start_batching_class = None
    neighborhood_classes = None

    def get_inited_batcher(self):
        articles: Articles = load_pickle(
            self.input()["instance"]["articles"].path
        )
        resources: Resources = load_pickle(
            self.input()["instance"]["resources"].path
        )
        layout: LayoutData = load_pickle(
            self.input()["instance"]["layout"].path
        )

        if self.routing_class is None:
            raise RuntimeError(
                f"{type(self).__name__} does not define routing_class."
            )

        if self.start_batching_class is None:
            raise RuntimeError(
                f"{type(self).__name__} does not define "
                "start_batching_class."
            )

        if not self.neighborhood_classes:
            raise RuntimeError(
                f"{type(self).__name__} does not define "
                "neighborhood_classes."
            )

        return LocalSearchBatching(
            pick_cart=resources.pick_cart,
            articles=articles,
            routing_class=self.routing_class,
            layout=layout,
            start_batching_class=self.start_batching_class,
            neighborhood_classes=self.neighborhood_classes,
            time_limit=self.pipeline_params.time_limit_sec,
            verbose=False,
        )


class ConfiguredClarkAndWrightBatching(MultiOrderBatching):
    abstract = True

    algorithm_card = None
    routing_class = None

    def get_inited_batcher(self):
        articles: Articles = load_pickle(
            self.input()["instance"]["articles"].path
        )
        resources: Resources = load_pickle(
            self.input()["instance"]["resources"].path
        )
        layout: LayoutData = load_pickle(
            self.input()["instance"]["layout"].path
        )

        if self.routing_class is None:
            raise RuntimeError(
                f"{type(self).__name__} does not define routing_class."
            )

        return ClarkAndWrightBatching(
            pick_cart=resources.pick_cart,
            articles=articles,
            routing_class=self.routing_class,
            layout=layout,
            time_limit=self.pipeline_params.time_limit_sec,
        )
