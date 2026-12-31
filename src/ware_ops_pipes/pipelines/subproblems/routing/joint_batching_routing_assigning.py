from ware_ops_algos.algorithms import CombinedBatchingRouting
from ware_ops_pipes.pipelines.templates.template_1 import CombinedBR


class CombinedBatchingRoutingAssigning(CombinedBR):
    abstract = False

    def _get_inited_router(self):
        return CombinedBatchingRouting(
            self._load_layout(),
            self._load_resources().pick_cart,
            time_limit=self.pipeline_params.time_limit_sec,
            gen_tour=self.pipeline_params.gen_tour,
            gen_item_sequence=True,
        )
