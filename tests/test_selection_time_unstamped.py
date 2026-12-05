"""A tier that ran no selection writes selection_started_at = 0; it must not become a latency.

A Snow agent that wins a job by an unannounced claim (`[SNOW_ADOPT]`) goes PENDING -> READY
without proposing it, so its level record has an `assigned_at` and a 0 selection start. Every
plotting consumer subtracted the 0 and reported the absolute epoch (~1.8e9 s) as a selection
time — on the Hier-990 smoke run (2026-12-05) the level-0 max read 1,796,444,873 s and the mean
1.3 Ms over 8,000 jobs. `evaluation/collect.py` already dropped these rows.
"""
import csv
import math

import pandas as pd

from evaluation.collect import selection_metrics
from plotting.data import selection_time

T0 = 1_796_444_000.0


def _frame():
    return pd.DataFrame({
        "job_id": [1, 2, 3, 4],
        "selection_started_at": [T0, 0.0, T0 + 5, None],
        "assigned_at": [T0 + 1.5, T0 + 2.0, T0 + 5.25, T0 + 3],
    })


def test_unstamped_selection_is_nan_not_the_epoch():
    s = selection_time(_frame())
    assert s.iloc[0] == 1.5
    assert math.isnan(s.iloc[1])          # the adopted claim: no selection ran here
    assert s.iloc[2] == 0.25
    assert math.isnan(s.iloc[3])
    assert s.max() < 10


def test_unassigned_job_has_no_selection_time():
    df = pd.DataFrame({"selection_started_at": [T0], "assigned_at": [0.0]})
    assert math.isnan(selection_time(df).iloc[0])


def test_plots_and_collector_agree():
    df = _frame()
    plotted = selection_time(df).dropna()
    collected = selection_metrics(df, "sel")
    assert collected["sel_n"] == len(plotted)
    assert math.isclose(collected["sel_p50"], plotted.quantile(0.5))


def test_coparent_extractor_keeps_the_job_but_not_its_selection(tmp_path):
    from extract_coparent_batch import extract_metrics
    path = tmp_path / "level0_jobs.csv"
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["job_id", "submitted_at", "selection_started_at", "assigned_at",
                    "completed_at", "scheduling_latency"])
        w.writerow([1, T0, T0 + 1, T0 + 2, T0 + 9, 2.0])
        w.writerow([2, T0, 0.0, T0 + 3, T0 + 9, 3.0])     # adopted claim
    m = extract_metrics(str(path))
    assert m["completed"] == 2
    assert m["mean_sel"] == 1.0


def test_boxplot_input_must_be_nan_free():
    """matplotlib draws no box for a series holding a NaN, so consumers drop them first."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    s = selection_time(_frame())
    fig, ax = plt.subplots()
    bp = ax.boxplot([s.dropna()], showfliers=False)
    assert all(math.isfinite(y) for y in bp["medians"][0].get_ydata())
    plt.close(fig)
    src = open("compare_dtn_runs.py").read()
    assert src.count("['selection_time'].dropna()") == 4
