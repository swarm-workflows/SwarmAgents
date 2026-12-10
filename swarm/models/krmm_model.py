# KrMM Jobs and partition specifications
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class KrMMJobSpec:

    experiment_id: str

    num_qubits: int
    recurrence_order: int
    num_snapshots: int

    application: str = "mixed_state_entanglement"
    algorithm: str = "online"

    subsystem_b: list[int] = field(default_factory=list)

    output_type: str = "trace"

    partition_size: int = 256

    def __post_init__(self):
        if self.num_qubits <= 0:
            raise ValueError("num_qubits must be positive")

        if self.recurrence_order <= 0:
            raise ValueError("recurrence_order must be positive")

        if self.num_snapshots <= 0:
            raise ValueError("num_snapshots must be positive")

        if self.partition_size <= 0:
            raise ValueError("partition_size must be positive")

        if self.recurrence_order > self.num_snapshots:
            raise ValueError(
                "recurrence_order cannot exceed num_snapshots"
            )

    @property
    def dimension(self):
        return 2 ** self.num_qubits

    @property
    def num_partitions(self):
        return (
            self.dimension + self.partition_size - 1
        ) // self.partition_size

    def to_dict(self):
        return {
            "experiment_id": self.experiment_id,
            "num_qubits": self.num_qubits,
            "recurrence_order": self.recurrence_order,
            "num_snapshots": self.num_snapshots,
            "application": self.application,
            "algorithm": self.algorithm,
            "subsystem_b": self.subsystem_b,
            "output_type": self.output_type,
            "partition_size": self.partition_size,
        }

    @classmethod
    def from_dict(cls, data):
        return cls(**data)


@dataclass
class KrMMPartitionSpec:

    experiment_id: str
    partition_id: int

    row_start: int
    row_end: int

    num_qubits: int
    recurrence_order: int

    algorithm: str = "online"
    output_type: str = "trace"

    @property
    def num_rows(self):
        return self.row_end - self.row_start

    def to_dict(self):
        return {
            "experiment_id": self.experiment_id,
            "partition_id": self.partition_id,
            "row_start": self.row_start,
            "row_end": self.row_end,
            "num_qubits": self.num_qubits,
            "recurrence_order": self.recurrence_order,
            "algorithm": self.algorithm,
            "output_type": self.output_type,
        }

    @classmethod
    def from_dict(cls, data):
        return cls(**data)