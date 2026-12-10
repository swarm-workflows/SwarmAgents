# Entanglement estimator based on the online recurrence relation for the partially transposed shadow.
def entanglement_coefficients(t, k):
    denominator = t + k - 1

    alpha = k / denominator
    beta = (t - 1) / denominator

    return alpha, beta


class OnlineEntanglementEstimator:

    def __init__(self, num_qubits, max_order, row_start, row_end):
        self.num_qubits = num_qubits
        self.max_order = max_order

        self.row_start = row_start
        self.row_end = row_end

        self.dimension = 2 ** num_qubits

        # One local recurrence state per moment order.
        # Each state contains only this partition's rows.
        self.states = {
            k: np.zeros(
                (row_end - row_start, self.dimension),
                dtype=np.complex128
            )
            for k in range(1, max_order + 1)
        }

    def process_snapshot(self, snapshot):
        """
        Update the row-local recurrence states.

        snapshot must provide the per-qubit factors needed
        to construct the partially transposed shadow.
        """
        raise NotImplementedError

    def get_partial_traces(self):
        """
        Return the local trace contributions for each order.
        """
        raise NotImplementedError