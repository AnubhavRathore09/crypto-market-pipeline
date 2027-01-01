import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

os.environ.setdefault("PROJECT", "test-project")

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline" / "loader"))

with patch("google.cloud.bigquery.Client"):
    import load as loader


def test_load_file_succeeds_and_removes_file(tmp_path):
    f = tmp_path / "part-000.parquet"
    f.write_bytes(b"parquet")

    mock_job = MagicMock()
    mock_job.result.return_value = None

    with patch.object(loader, "bq") as mock_bq:
        mock_bq.load_table_from_file.return_value = mock_job
        loader.load_file("candles", str(f))

    assert not f.exists()
    mock_bq.load_table_from_file.assert_called_once()


def test_load_file_conflict_already_succeeded(tmp_path):
    from google.api_core.exceptions import Conflict

    f = tmp_path / "part-001.parquet"
    f.write_bytes(b"parquet")

    existing_job = MagicMock()
    existing_job.result.return_value = None

    with patch.object(loader, "bq") as mock_bq:
        mock_bq.load_table_from_file.side_effect = Conflict("duplicate job")
        mock_bq.get_job.return_value = existing_job
        loader.load_file("candles", str(f))

    assert not f.exists()
    mock_bq.get_job.assert_called_once()


def test_load_file_retries_then_quarantines(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    src_dir = tmp_path / "data" / "candles"
    src_dir.mkdir(parents=True)
    f = src_dir / "bad.parquet"
    f.write_bytes(b"bad")

    with patch.object(loader, "bq") as mock_bq, patch.object(loader.time, "sleep"):
        mock_bq.load_table_from_file.side_effect = RuntimeError("BQ error")
        loader.load_file("candles", str(f))

    assert not f.exists()
    assert (tmp_path / "data" / "failed" / "candles" / "bad.parquet").exists()
    assert mock_bq.load_table_from_file.call_count == loader.MAX_RETRIES


def test_load_file_ambiguous_timeout_then_conflict_confirms_success(tmp_path):
    from google.api_core.exceptions import Conflict

    f = tmp_path / "part-timeout.parquet"
    f.write_bytes(b"parquet")

    existing_job = MagicMock()
    existing_job.result.return_value = None

    with patch.object(loader, "bq") as mock_bq, patch.object(loader.time, "sleep"):
        mock_bq.load_table_from_file.side_effect = [
            TimeoutError("Client timed out waiting for BigQuery response"),
            Conflict("Job already exists"),
        ]
        mock_bq.get_job.return_value = existing_job
        loader.load_file("candles", str(f))

    assert not f.exists()
    assert mock_bq.load_table_from_file.call_count == 2
    mock_bq.get_job.assert_called_once()
