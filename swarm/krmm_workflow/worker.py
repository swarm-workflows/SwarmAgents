# Execute a row partition
class KrMMWorker:

    def __init__(
        self,
        partition,
        snapshot_store,
        checkpoint_store,
    ):

        self.partition = partition

        self.snapshot_store = snapshot_store
        self.checkpoint_store = checkpoint_store

        self.estimator = None

    def initialize(self):

        state = self.checkpoint_store.load(
            self.partition.experiment_id,
            self.partition.partition_id,
        )

        if state is not None:
            self.restore(state)
            return

        from swarm.krmm_workflow.entanglement_detection import (
            OnlineEntanglementEstimator
        )

        self.estimator = OnlineEntanglementEstimator(
            num_qubits=self.partition.num_qubits,
            max_order=self.partition.recurrence_order,
            row_start=self.partition.row_start,
            row_end=self.partition.row_end,
        )

    def execute(self):

        self.initialize()

        snapshots = self.snapshot_store.read_all(
            self.partition.experiment_id
        )

        for snapshot in snapshots:

            self.estimator.process_snapshot(snapshot)

            self.checkpoint()

        result = self.estimator.get_partial_traces()

        return {
            "experiment_id": self.partition.experiment_id,
            "partition_id": self.partition.partition_id,
            "row_start": self.partition.row_start,
            "row_end": self.partition.row_end,
            "result": result,
        }

    def checkpoint(self):
        raise NotImplementedError

    def restore(self, state):
        raise NotImplementedError