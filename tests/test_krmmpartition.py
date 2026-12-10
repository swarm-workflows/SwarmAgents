from swarm.models.krmm_model import KrMMJobSpec
from swarm.krmm_workflow.partition import create_partitions


def test_partition_coverage():

    spec = KrMMJobSpec(
        experiment_id="test",
        num_qubits=4,
        recurrence_order=3,
        num_snapshots=100,
        partition_size=4,
    )

    partitions = create_partitions(spec)

    assert len(partitions) == 4

    covered = []

    for partition in partitions:
        covered.extend(
            range(
                partition.row_start,
                partition.row_end
            )
        )

    assert covered == list(range(16))