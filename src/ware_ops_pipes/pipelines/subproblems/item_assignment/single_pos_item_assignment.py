from ware_ops_algos.algorithms import SinglePosItemAssignment, RatliffRosenthalRouting
from ware_ops_algos.domain_models import StorageLocations, LayoutData
from ware_ops_pipes.pipelines.templates.template_1 import AbstractItemAssignment
from ware_ops_pipes.pipelines.io_helpers import load_pickle


class SinglePosIA(AbstractItemAssignment):
    abstract = False

    def get_inited_item_assigner(self):
        storage_locations: StorageLocations = load_pickle(self.input()["instance"]["storage"].path)
        layout: LayoutData = load_pickle(self.input()["instance"]["layout"].path)
        return SinglePosItemAssignment(
            storage_locations=storage_locations,
            routing_class=RatliffRosenthalRouting,
            layout=layout,
        )
