import numpy as np

from swarm.krmm_workflow.srm import srm, krmv


def test_srm_against_dense():

    rng = np.random.default_rng(42)

    row = (
        rng.normal(size=8)
        + 1j * rng.normal(size=8)
    )

    factor = (
        rng.normal(size=(2, 2))
        + 1j * rng.normal(size=(2, 2))
    )

    expected = row @ factor

    actual = srm(row, factor)

    np.testing.assert_allclose(
        actual,
        expected,
        rtol=1e-12,
        atol=1e-12
    )


def test_krmv_against_dense():

    rng = np.random.default_rng(42)

    row = rng.normal(size=8) + 1j * rng.normal(size=8)

    factors = [
        rng.normal(size=(2, 2))
        + 1j * rng.normal(size=(2, 2))
        for _ in range(3)
    ]

    dense = np.kron(
        np.kron(factors[0], factors[1]),
        factors[2]
    )

    expected = row @ dense
    actual = krmv(row, factors)

    np.testing.assert_allclose(
        actual,
        expected,
        rtol=1e-12,
        atol=1e-12
    )