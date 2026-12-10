# Mathematical recurrence
import numpy as np

from swarm.krmm_workflow.srm import krmv


def recurrence_step(
    a_row,
    factors,
    previous_row,
    alpha,
    beta,
):
    """
    Compute one row of one KrMM recurrence step.
    """

    product = krmv(a_row, factors)

    return (
        alpha * product
        + beta * previous_row
    )


def initialize_row(dimension):
    return np.zeros(
        dimension,
        dtype=np.complex128
    )


def trace_contribution(row_index, row):
    """
    Contribution of one row to the matrix trace.
    """

    return row[row_index]