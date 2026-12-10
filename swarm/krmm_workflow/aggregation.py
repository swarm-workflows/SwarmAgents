# Combine partial results
import numpy as np


class KrMMAggregator:

    def __init__(self, expected_partitions):

        self.expected_partitions = expected_partitions

        self.results = {}

    def add_result(self, result):

        partition_id = result["partition_id"]

        if partition_id in self.results:
            raise ValueError(
                f"Duplicate partition result: {partition_id}"
            )

        self.results[partition_id] = result["result"]

    def is_complete(self):

        return (
            len(self.results)
            == self.expected_partitions
        )

    def aggregate(self):

        if not self.is_complete():
            raise RuntimeError(
                "Not all partitions have completed"
            )

        result = {}

        for partial in self.results.values():

            for order, value in partial.items():

                result[order] = (
                    result.get(order, 0)
                    + value
                )

        return result