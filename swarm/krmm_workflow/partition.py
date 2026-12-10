# Divide the row space into chunks
from swarm.models.krmm_model import (
    KrMMJobSpec,
    KrMMPartitionSpec,
)


def create_partitions(
    spec: KrMMJobSpec,
) -> list[KrMMPartitionSpec]:

    partitions = []

    dimension = spec.dimension
    partition_size = spec.partition_size

    partition_id = 0

    for start in range(0, dimension, partition_size):

        end = min(
            start + partition_size,
            dimension
        )

        partitions.append(
            KrMMPartitionSpec(
                experiment_id=spec.experiment_id,
                partition_id=partition_id,
                row_start=start,
                row_end=end,
                num_qubits=spec.num_qubits,
                recurrence_order=spec.recurrence_order,
                algorithm=spec.algorithm,
                output_type=spec.output_type,
            )
        )

        partition_id += 1

    return partitions