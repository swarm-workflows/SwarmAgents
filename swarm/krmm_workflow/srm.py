# Sliced-row-multiply implementation

import numpy as np


def srm(row: np.ndarray, factor: np.ndarray) -> np.ndarray:
    """
    Apply one 2x2 Kronecker factor to a row vector.

    Does not construct the full Kronecker matrix.
    """

    row = np.asarray(row, dtype=np.complex128)
    factor = np.asarray(factor, dtype=np.complex128)

    if row.ndim != 1:
        raise ValueError("row must be one-dimensional")

    if row.size % 2:
        raise ValueError("row length must be even")

    if factor.shape != (2, 2):
        raise ValueError("factor must have shape (2, 2)")

    even = row[0::2]
    odd = row[1::2]

    a, c = factor[0, 0], factor[0, 1]
    b, d = factor[1, 0], factor[1, 1]

    first = a * even + b * odd
    second = c * even + d * odd

    return np.concatenate((first, second))


def krmv(row: np.ndarray, factors: list[np.ndarray]) -> np.ndarray:
    """
    Apply a Kronecker product of 2x2 factors to a row vector.

    Convention:
        F = kron(G0, G1, ..., Gn)

    Right multiplication requires applying the factors
    from right to left.
    """

    result = np.asarray(row, dtype=np.complex128).copy()

    for factor in reversed(factors):
        result = srm(result, factor)

    return result
