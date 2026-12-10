# Encoding classical shadow snapshots
from dataclasses import dataclass
import numpy as np


@dataclass
class ShadowSnapshot:

    snapshot_id: int

    outcomes: np.ndarray

    local_factors: list[np.ndarray]

    def to_dict(self):

        return {
            "snapshot_id": self.snapshot_id,
            "outcomes": self.outcomes.tolist(),
            "local_factors": [
                factor.tolist()
                for factor in self.local_factors
            ],
        }

    @classmethod
    def from_dict(cls, data):

        return cls(
            snapshot_id=data["snapshot_id"],
            outcomes=np.asarray(data["outcomes"]),
            local_factors=[
                np.asarray(f)
                for f in data["local_factors"]
            ],
        )

def partial_transpose_factors(
    factors,
    subsystem_b,
):
    """
    Apply partial transpose on subsystem B.

    For a tensor-product snapshot, transpose the local
    factor associated with every qubit in subsystem B.
    """

    result = []

    for qubit, factor in enumerate(factors):

        if qubit in subsystem_b:
            result.append(factor.T.copy())
        else:
            result.append(factor.copy())

    return result