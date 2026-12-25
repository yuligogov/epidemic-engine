"""Score one feature row with a stored model version, in plain Python.

This is the only scoring code in the Engine. The inference service calls it
for every decision, and the parity check calls it to compare with Spark's
probabilities, so the two can never drift apart.

A model version is stored in PostgreSQL as numbers (``model_versions``):
feature names in order, one coefficient list and one intercept per class,
the scaler's mean and standard deviation, and the value that fills a missing
feature. Scoring reproduces Spark's pipeline:

1. take the features in the model's order, filling a missing (None or NaN)
   value with its fill value;
2. scale each one like Spark's StandardScaler(withMean=True, withStd=True):
   (value - mean) / std, or 0.0 when std is 0;
3. compute each class's margin, intercept + coefficients . scaled values;
4. turn the margins into probabilities with softmax, like Spark's
   multinomial LogisticRegression;
5. decide the class with the highest probability (the first one on a tie,
   like Spark's argmax).

``explain`` gives the top features behind a decision.

Setting the environment variable ``BREAK_FEATURE_ORDER=1`` swaps the first
two features before scoring. It exists only to produce a rejected model
version for the evidence without committing broken code; never set it on the
inference service. ``BREAK_EXPLANATION=1`` is the same idea for ``explain``:
it returns the least important features instead, so only the explanation
part of the parity check fails.
"""

import json
import math
import os
from dataclasses import dataclass

DEFAULT_CLASSES = ("LOW", "WATCH", "ALERT")


@dataclass(frozen=True)
class Model:
    """The numbers of one model version, ready for scoring."""

    version_id: str
    classes: tuple
    feature_names: tuple
    coefficients: tuple  # one tuple per class, in feature order
    intercepts: tuple  # one per class
    scaler_mean: tuple
    scaler_std: tuple
    fill_values: tuple


def _json(value):
    """Columns come back from PostgreSQL as Python objects or JSON text."""
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def model_from_row(row):
    """Build a Model from a ``model_versions`` row (a dict) and check its shape.

    Raises:
        ValueError: If the stored lists do not line up with each other.
    """
    classes = tuple(_json(row.get("classes")) or DEFAULT_CLASSES)
    names = tuple(_json(row["feature_names"]))
    coefficients = tuple(tuple(float(c) for c in per_class)
                         for per_class in _json(row["coefficients"]))
    intercepts = tuple(float(i) for i in _json(row["intercepts"]))
    mean = tuple(float(m) for m in _json(row["scaler_mean"]))
    std = tuple(float(s) for s in _json(row["scaler_std"]))
    fill = tuple(float(f) for f in _json(row["fill_values"]))

    n = len(names)
    if len(coefficients) != len(classes) or len(intercepts) != len(classes):
        raise ValueError("model needs one coefficient list and one intercept per class")
    if any(len(per_class) != n for per_class in coefficients):
        raise ValueError("each class needs one coefficient per feature")
    if not len(mean) == len(std) == len(fill) == n:
        raise ValueError("scaler_mean, scaler_std and fill_values need one value per feature")

    return Model(str(row["version_id"]), classes, names, coefficients,
                 intercepts, mean, std, fill)


def _missing(value):
    return value is None or (isinstance(value, float) and math.isnan(value))


def feature_vector(model, row):
    """Return the scaled features of one row, in the model's order.

    Args:
        model: A Model.
        row: A mapping from feature name to value, such as a
            ``features_hourly`` row. A missing key counts as a missing value.
    """
    raw = []
    for name, fill in zip(model.feature_names, model.fill_values):
        value = row.get(name)
        raw.append(fill if _missing(value) else float(value))

    if os.environ.get("BREAK_FEATURE_ORDER") == "1" and len(raw) > 1:
        raw[0], raw[1] = raw[1], raw[0]  # deliberate fault, see module docstring

    return [
        0.0 if std == 0 else (value - mean) / std
        for value, mean, std in zip(raw, model.scaler_mean, model.scaler_std)
    ]


def probabilities(model, row):
    """Return ``{class: probability}`` for one row."""
    x = feature_vector(model, row)
    margins = [
        intercept + math.fsum(c * v for c, v in zip(coefs, x))
        for coefs, intercept in zip(model.coefficients, model.intercepts)
    ]
    top = max(margins)  # subtract the largest margin so exp() cannot overflow
    exps = [math.exp(m - top) for m in margins]
    total = math.fsum(exps)
    return {cls: e / total for cls, e in zip(model.classes, exps)}


def explain(model, row, decision, top=3):
    """The ``top`` features that moved the decision most, biggest first.

    A feature's contribution is its scaled value times the decided class's
    coefficient. Positive pushed toward the decision, negative away from it.
    """
    x = feature_vector(model, row)
    coefs = model.coefficients[model.classes.index(decision)]
    contributions = [{"feature": name, "contribution": c * v}
                     for name, c, v in zip(model.feature_names, coefs, x)]
    # sorted() is stable, so ties keep the model's feature order.
    ranked = sorted(contributions, key=lambda f: -abs(f["contribution"]))
    if os.environ.get("BREAK_EXPLANATION") == "1":
        ranked.reverse()
    return ranked[:top]


def score(model, row):
    """Return ``(decision, {class: probability})`` for one row.

    The decision is the class with the highest probability; on a tie, the
    first in the model's class order.
    """
    probs = probabilities(model, row)
    decision = max(model.classes, key=lambda cls: (probs[cls], -model.classes.index(cls)))
    return decision, probs
