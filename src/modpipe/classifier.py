"""Toxicity classifier: character n-gram TF-IDF + logistic regression.

Character n-grams are cheap, fast at inference (well under a millisecond per
post on a laptop) and hold up reasonably against misspellings like "id1ot".
Run `python -m modpipe.classifier --out models/toxicity.joblib` to train. Pass
`--csv path/to/train.csv` to train on a real dataset such as the Jigsaw Toxic
Comment Classification data (columns `comment_text` and `toxic`); otherwise
the synthetic generator in synth.py is used.
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from dataclasses import dataclass
from pathlib import Path

import joblib
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import precision_recall_fscore_support, roc_auc_score
from sklearn.pipeline import Pipeline, make_pipeline

from . import synth


@dataclass
class ToxicityModel:
    """A trained scikit-learn pipeline plus a version string.

    The version is stored with every decision, so if a new model release
    changes behavior we can compare decisions before and after.
    """

    pipeline: Pipeline  # vectorizer + classifier, applied together
    version: str

    def score(self, texts: list[str]) -> list[float]:
        """Probability that each text is toxic. Batched for throughput."""
        if not texts:
            return []
        # predict_proba returns one row per text: [P(not toxic), P(toxic)].
        # Column 1 is the probability of the toxic class.
        return self.pipeline.predict_proba(texts)[:, 1].tolist()

    def save(self, path: str | Path) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        # joblib is the standard way to persist scikit-learn objects (efficient for numpy arrays).
        # Only load model files you created yourself: unpickling can run arbitrary code.
        joblib.dump({"pipeline": self.pipeline, "version": self.version}, path)

    @classmethod
    def load(cls, path: str | Path) -> ToxicityModel:
        d = joblib.load(path)
        return cls(d["pipeline"], d["version"])


def build_pipeline() -> Pipeline:
    return make_pipeline(
        # Turn text into numbers. "char_wb" = character n-grams inside word boundaries,
        # here 2 to 5 characters long ("id", "idi", "idio", "idiot"). Misspellings like
        # "id1ot" still share most n-grams with "idiot", so the model is harder to dodge
        # than one built on whole words.
        #   min_df=2        ignore n-grams seen in fewer than 2 training texts (noise)
        #   sublinear_tf    use log(count) so a repeated n-gram doesn't dominate
        TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 5), min_df=2, sublinear_tf=True, lowercase=True),
        # Logistic regression: a fast, well-calibrated linear classifier that outputs probabilities.
        # class_weight="balanced" compensates for there being fewer toxic than benign examples.
        LogisticRegression(max_iter=1000, class_weight="balanced"),
    )


def train(texts: list[str], labels: list[int], version: str | None = None) -> ToxicityModel:
    pipe = build_pipeline()
    pipe.fit(texts, labels)
    return ToxicityModel(pipe, version or time.strftime("tox-%Y%m%d-%H%M%S"))


def evaluate(model: ToxicityModel, texts: list[str], labels: list[int], threshold: float = 0.5) -> dict:
    probs = model.score(texts)
    preds = [int(p >= threshold) for p in probs]
    # precision: of the posts we flagged, how many were really toxic (false positives hurt creators)
    # recall:    of the truly toxic posts, how many we caught (false negatives hurt users)
    # roc_auc:   how well scores rank toxic above benign, independent of any one threshold
    p, r, f, _ = precision_recall_fscore_support(labels, preds, average="binary", zero_division=0)
    return {"precision": round(p, 3), "recall": round(r, 3), "f1": round(f, 3),
            "roc_auc": round(roc_auc_score(labels, probs), 3), "n": len(labels)}


def _read_csv(path: Path, limit: int | None) -> tuple[list[str], list[int]]:
    texts, labels = [], []
    with path.open(newline="", encoding="utf-8") as fh:
        for i, row in enumerate(csv.DictReader(fh)):
            if limit and i >= limit:
                break
            texts.append(row["comment_text"])
            labels.append(int(row["toxic"]))
    return texts, labels


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", default="models/toxicity.joblib")
    ap.add_argument("--csv", type=Path, help="labeled CSV with comment_text,toxic columns")
    ap.add_argument("--limit", type=int, default=None)
    args = ap.parse_args()

    if args.csv:
        texts, labels = _read_csv(args.csv, args.limit)
        cut = int(len(texts) * 0.8)  # simple 80/20 train/test split
        train_x, train_y, test_x, test_y = texts[:cut], labels[:cut], texts[cut:], labels[cut:]
    else:
        train_x, train_y = synth.labeled(4000, "train", seed=1)
        # Test on sentence templates the model never saw in training. Testing on the
        # same templates would only measure memorization and give a misleadingly high score.
        test_x, test_y = synth.labeled(1000, "holdout", seed=2)

    model = train(train_x, train_y)
    metrics = evaluate(model, test_x, test_y)
    model.save(args.out)
    print(json.dumps({"model_version": model.version, "saved_to": args.out, "holdout": metrics}, indent=2))


if __name__ == "__main__":
    main()
