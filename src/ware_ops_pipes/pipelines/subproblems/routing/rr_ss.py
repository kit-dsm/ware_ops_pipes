from ware_ops_algos.algorithms import RatliffRosenthalRoutingNF
from ware_ops_pipes.pipelines.templates.template_1 import CombinedIAR


class RatliffRosenthalNF(CombinedIAR):
    """Chooses the locations and the tour of every order together.

    The orders are planned one after another, and each one takes its goods from the stock. So the
    distance is optimal only for each order on its own, with the stock that is left, and not for all
    orders together.
    """

    abstract = False

    def _get_inited_router(self):
        return RatliffRosenthalRoutingNF(self._load_layout(), self._load_storage())
