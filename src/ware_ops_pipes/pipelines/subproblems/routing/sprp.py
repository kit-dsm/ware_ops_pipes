from ware_ops_algos.algorithms import RatliffRosenthalRouting
from ware_ops_pipes.pipelines.templates.template_1 import PickerRouting


class RatliffRosenthal(PickerRouting):
    abstract = False

    def _get_inited_router(self):
        return RatliffRosenthalRouting(
            self._load_layout(),
            gen_tour=self.pipeline_params.gen_tour,
            gen_item_sequence=True,
        )
