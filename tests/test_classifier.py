from modpipe import synth
from modpipe.classifier import ToxicityModel, evaluate


def test_generalizes_to_unseen_templates(model):
    x, y = synth.labeled(500, "holdout", seed=7)
    m = evaluate(model, x, y)
    assert m["roc_auc"] > 0.95
    assert m["f1"] > 0.85


def test_scores_are_probabilities_and_ordered(model):
    benign, toxic = model.score(["I really enjoyed this recipe", "shut up you pathetic loser"])
    assert 0 <= benign < 0.5 < toxic <= 1


def test_empty_batch(model):
    assert model.score([]) == []


def test_save_load_roundtrip(model, tmp_path):
    path = tmp_path / "m.joblib"
    model.save(path)
    loaded = ToxicityModel.load(path)
    assert loaded.version == "test-model"
    assert loaded.score(["hi"]) == model.score(["hi"])
