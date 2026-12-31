import ast
import py_compile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load_fmt_vol():
    """Extract _fmt_vol from dashboard/app.py without executing Streamlit UI code."""
    app_path = ROOT / "dashboard" / "app.py"
    tree = ast.parse(app_path.read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "_fmt_vol":
            mod = ast.Module(body=[node], type_ignores=[])
            ns = {}
            exec(compile(mod, filename=str(app_path), mode="exec"), ns)
            return ns["_fmt_vol"]
    raise AssertionError("_fmt_vol function not found in dashboard/app.py")


def test_fmt_vol_billions_and_millions():
    fmt = _load_fmt_vol()
    assert fmt(5_433_740_300_000) == "5.43T"
    assert fmt(2_219_457_537_217) == "2.22T"
    assert fmt(1_500_000_000) == "1.50B"
    assert fmt(45_600_000) == "45.60M"
    assert fmt(12_340) == "12.34K"
    assert fmt(250.5) == "250.50"
    assert fmt("N/A") == "N/A"


def test_python_files_compile():
    targets = [
        ROOT / "dashboard" / "app.py",
        ROOT / "pipeline" / "scripts" / "sync_candles_bq.py",
    ]
    for path in targets:
        if path.exists():
            py_compile.compile(str(path), doraise=True)
