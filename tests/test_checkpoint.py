"""Unit tests for CheckpointDoctor streaming checkpoint analyzer."""

from __future__ import annotations

from dlt_doctor.checkpoint import CheckpointDoctor, CheckpointIntegrityStatus


def test_checkpoint_healthy():
    doctor = CheckpointDoctor()
    report = doctor.audit_checkpoint_state("/Volumes/main/checkpoints/orders")

    # A remote URI cannot be read here, so it must not be reported as verified-healthy.
    assert report.status == CheckpointIntegrityStatus.UNVERIFIED
    assert report.latest_batch_id is None
    assert len(report.uncommitted_batches) == 0


def test_checkpoint_empty_local_dir_is_unverified(tmp_path):
    report = CheckpointDoctor().audit_checkpoint_state(str(tmp_path))
    assert report.status == CheckpointIntegrityStatus.UNVERIFIED
    assert report.latest_batch_id is None


def test_checkpoint_real_dir_is_healthy(tmp_path):
    (tmp_path / "offsets").mkdir()
    (tmp_path / "commits").mkdir()
    (tmp_path / "offsets" / "7").write_text("x")
    (tmp_path / "commits" / "7").write_text("x")
    report = CheckpointDoctor().audit_checkpoint_state(str(tmp_path))
    assert report.status == CheckpointIntegrityStatus.HEALTHY
    assert report.latest_batch_id == 7


def test_cli_checkpoint_missing_path(tmp_path, capsys):
    from dlt_doctor.cli.main import main

    assert main(["checkpoint", str(tmp_path / "nope")]) == 2
    assert "not found" in capsys.readouterr().err


def test_cli_analyze_binary_file_no_traceback(tmp_path, capsys):
    from dlt_doctor.cli.main import main

    f = tmp_path / "bin.py"
    f.write_bytes(b"\xff\xfe bad")
    assert main(["analyze", str(f)]) == 2
    assert "UTF-8" in capsys.readouterr().err


def test_checkpoint_uncommitted_batch():
    doctor = CheckpointDoctor()
    report = doctor.audit_checkpoint_state(
        "/Volumes/main/checkpoints/orders",
        latest_offset_batch=102,
        latest_commit_batch=100,
    )

    assert report.status == CheckpointIntegrityStatus.SUSPECT
    assert 101 in report.uncommitted_batches
    assert 102 in report.uncommitted_batches


def test_checkpoint_incompatible_state_keys():
    doctor = CheckpointDoctor()
    report = doctor.audit_checkpoint_state(
        "/Volumes/main/checkpoints/orders",
        has_stateful_operators=True,
        aggregation_keys_changed=True,
    )

    assert report.status == CheckpointIntegrityStatus.INCOMPATIBLE
    assert any("IllegalStateException" in issue for issue in report.issues)
    assert len(report.safe_migration_procedure) >= 3
