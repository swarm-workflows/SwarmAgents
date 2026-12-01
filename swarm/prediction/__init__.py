"""Runtime prediction: a REST client for the PegasusOracle service and the job annotation
built on it. See docs/RUNTIME_PREDICTION_PLAN.md."""

from swarm.prediction.client import (  # noqa: F401
    MODES,
    ReferenceSlot,
    RuntimePredictionError,
    RuntimePredictorClient,
    features_for_job,
    job_inputs,
    pegasus_job_name,
    predict_jobs,
)
