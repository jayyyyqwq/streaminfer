"""Train a small MLP on the scikit-learn digits dataset and write it as an ONNX graph.

    uv run --python 3.12 --no-project --with numpy --with scikit-learn --with onnx \
        --with onnxruntime tools/make_model.py

Outputs (committed, so the Java build needs no Python):
  src/main/resources/models/digits-mlp.onnx    the model, input "features" [N, 64]
  src/main/resources/models/digits-sample.json 360 held-out vectors for the benchmark
  src/test/resources/digits-expected.json      30 vectors with scikit-learn's predictions
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
from onnx import TensorProto, helper, numpy_helper
from sklearn.datasets import load_digits
from sklearn.model_selection import train_test_split
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

ROOT = Path(__file__).resolve().parent.parent
HIDDEN = (128, 64)


def to_onnx(pipe: Pipeline) -> onnx.ModelProto:
    """Scaler + ReLU MLP + softmax as one ONNX graph (input features, output probabilities)."""
    scaler: StandardScaler = pipe.named_steps["scale"]
    mlp: MLPClassifier = pipe.named_steps["mlp"]
    inits = [
        numpy_helper.from_array(np.asarray(scaler.mean_, np.float32), "mean"),
        numpy_helper.from_array(np.asarray(1.0 / scaler.scale_, np.float32), "inv_scale"),
    ]
    nodes = [
        helper.make_node("Sub", ["features", "mean"], ["centred"]),
        helper.make_node("Mul", ["centred", "inv_scale"], ["x0"]),
    ]
    current = "x0"
    last = len(mlp.coefs_) - 1
    for i, (w, b) in enumerate(zip(mlp.coefs_, mlp.intercepts_, strict=True)):
        inits += [
            numpy_helper.from_array(np.asarray(w, np.float32), f"w{i}"),
            numpy_helper.from_array(np.asarray(b, np.float32), f"b{i}"),
        ]
        nodes.append(helper.make_node("MatMul", [current, f"w{i}"], [f"mm{i}"]))
        nodes.append(helper.make_node("Add", [f"mm{i}", f"b{i}"], [f"z{i}"]))
        if i == last:
            nodes.append(helper.make_node("Softmax", [f"z{i}"], ["probabilities"], axis=1))
        else:
            nodes.append(helper.make_node("Relu", [f"z{i}"], [f"a{i}"]))
            current = f"a{i}"

    graph = helper.make_graph(
        nodes,
        "digits-mlp",
        [helper.make_tensor_value_info("features", TensorProto.FLOAT, ["batch", 64])],
        [helper.make_tensor_value_info("probabilities", TensorProto.FLOAT, ["batch", 10])],
        initializer=inits,
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 13)])
    model.ir_version = 8
    onnx.checker.check_model(model)
    return model


def main() -> None:
    x, y = load_digits(return_X_y=True)
    x = x.astype(np.float32)
    x_train, x_test, y_train, y_test = train_test_split(x, y, test_size=0.2, random_state=0, stratify=y)
    pipe = Pipeline(
        [("scale", StandardScaler()), ("mlp", MLPClassifier(HIDDEN, max_iter=400, random_state=0))]
    ).fit(x_train, y_train)
    accuracy = pipe.score(x_test, y_test)

    model = to_onnx(pipe)
    out = ROOT / "src/main/resources/models"
    out.mkdir(parents=True, exist_ok=True)
    onnx.save(model, out / "digits-mlp.onnx")

    # The ONNX graph must reproduce scikit-learn, or the Java tests would prove nothing.
    session = ort.InferenceSession(str(out / "digits-mlp.onnx"))
    got = session.run(None, {"features": x_test})[0]
    want = pipe.predict_proba(x_test)
    assert np.allclose(got, want, atol=1e-4), float(np.abs(got - want).max())
    assert (got.argmax(1) == pipe.predict(x_test)).all()

    (out / "digits-sample.json").write_text(
        json.dumps({"features": x_test.tolist(), "labels": y_test.tolist()}), encoding="utf-8"
    )
    expected = {
        "features": x_test[:30].tolist(),
        "labels": pipe.predict(x_test[:30]).tolist(),
        "probabilities": want[:30].round(6).tolist(),
    }
    test_dir = ROOT / "src/test/resources"
    test_dir.mkdir(parents=True, exist_ok=True)
    (test_dir / "digits-expected.json").write_text(json.dumps(expected), encoding="utf-8")
    print(f"test accuracy {accuracy:.3f}; model {(out / 'digits-mlp.onnx').stat().st_size} bytes; matches sklearn")


if __name__ == "__main__":
    main()
