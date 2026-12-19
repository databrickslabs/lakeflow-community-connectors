"""Tests for how the test harness resolves ``CONNECTOR_TEST_MODE``.

Pins the mode each value resolves to, with and without a simulator spec,
whether the spec and corpus are handed to the simulator (which is what
makes a live run write the drift report), and when the write-back tests
run. ``record`` is a deprecated alias of ``live``: it resolves the same,
but the write-back tests stay skipped for it.

Lives under ``tests/unit/libs/`` so the CI libs job collects it; that job
also runs when ``tests/unit/sources/test_suite.py`` changes.
"""

import warnings

import pytest

from databricks.labs.community_connector.source_simulator import (
    MODE_ENV,
    MODE_LIVE,
    MODE_REPLAY,
    MODE_SIMULATE,
)
from tests.unit.sources import test_suite
from tests.unit.sources.test_suite import LakeflowConnectTests
from tests.unit.sources.test_write_back_suite import LakeflowConnectWriteBackTests


class _FakeConnectorTests(LakeflowConnectTests):
    """Minimal harness subclass; paths are stubbed so no files are read."""

    connector_class = object

    @classmethod
    def _simulator_spec_path(cls):
        return "spec.yaml"

    @classmethod
    def _simulator_corpus_dir(cls):
        return "corpus"

    @classmethod
    def _cassette_path(cls):
        return "cassette.json"


class _WithSpec(_FakeConnectorTests):
    simulator_source = "fake"


class _WithoutSpec(_FakeConnectorTests):
    simulator_source = None


@pytest.fixture(autouse=True)
def _reset_record_warning(monkeypatch):
    monkeypatch.setattr(test_suite, "_RECORD_ALIAS_WARNED", False, raising=False)


@pytest.mark.parametrize(
    ("env_value", "simulator_source", "expected"),
    [
        (None, "fake", MODE_SIMULATE),
        ("", "fake", MODE_SIMULATE),
        ("simulate", "fake", MODE_SIMULATE),
        ("replay", "fake", MODE_SIMULATE),
        ("live", "fake", MODE_LIVE),
        ("record", "fake", MODE_LIVE),
        (" RECORD ", "fake", MODE_LIVE),
        (None, None, MODE_LIVE),
        ("live", None, MODE_LIVE),
        ("record", None, MODE_LIVE),
        ("replay", None, MODE_REPLAY),
    ],
)
def test_each_mode_value_resolves_as_documented(monkeypatch, env_value, simulator_source, expected):
    # Arrange: ``None`` means the variable is unset.
    if env_value is None:
        monkeypatch.delenv(MODE_ENV, raising=False)
    else:
        monkeypatch.setenv(MODE_ENV, env_value)

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        mode = test_suite._resolve_env_mode_for_simulator(  # pylint: disable=protected-access
            simulator_source
        )

    # Assert
    assert mode == expected


@pytest.mark.parametrize("env_value", ["live", "record"])
def test_live_and_record_with_a_spec_pass_the_spec_to_the_simulator(monkeypatch, env_value):
    # Arrange
    monkeypatch.setenv(MODE_ENV, env_value)

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        kwargs = _WithSpec._resolve_mode_and_simulator_args()  # pylint: disable=protected-access

    # Assert: the drift report needs the spec and corpus.
    assert kwargs["mode"] == MODE_LIVE
    assert kwargs["spec_path"] == "spec.yaml"
    assert kwargs["corpus_dir"] == "corpus"


@pytest.mark.parametrize("env_value", ["live", "record"])
def test_live_and_record_without_a_spec_pass_no_spec(monkeypatch, env_value):
    # Arrange
    monkeypatch.setenv(MODE_ENV, env_value)

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        kwargs = _WithoutSpec._resolve_mode_and_simulator_args()  # pylint: disable=protected-access

    # Assert
    assert kwargs["mode"] == MODE_LIVE
    assert "spec_path" not in kwargs


def test_simulate_default_passes_the_spec_without_a_cassette(monkeypatch):
    # Arrange
    monkeypatch.delenv(MODE_ENV, raising=False)

    # Act
    kwargs = _WithSpec._resolve_mode_and_simulator_args()  # pylint: disable=protected-access

    # Assert
    assert kwargs["mode"] == MODE_SIMULATE
    assert kwargs["spec_path"] == "spec.yaml"
    assert "cassette_path" not in kwargs


def test_record_warns_once_per_session(monkeypatch):
    # Arrange
    monkeypatch.setenv(MODE_ENV, "record")

    # Act
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        test_suite._resolve_env_mode_for_simulator("fake")  # pylint: disable=protected-access
        test_suite._resolve_env_mode_for_simulator("fake")  # pylint: disable=protected-access

    # Assert
    deprecations = [w for w in caught if issubclass(w.category, DeprecationWarning)]
    assert len(deprecations) == 1
    assert "CONNECTOR_TEST_MODE=live" in str(deprecations[0].message)


def test_live_does_not_warn(monkeypatch):
    # Arrange
    monkeypatch.setenv(MODE_ENV, "live")

    # Act
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        test_suite._resolve_env_mode_for_simulator("fake")  # pylint: disable=protected-access

    # Assert
    assert not [w for w in caught if issubclass(w.category, DeprecationWarning)]


class _WriteBackWithSpec(LakeflowConnectWriteBackTests, _WithSpec):
    """A write-back test class with a simulator spec."""


class _WriteBackWithoutSpec(LakeflowConnectWriteBackTests, _WithoutSpec):
    """A write-back test class without a simulator spec."""


@pytest.mark.parametrize(
    ("env_value", "runs"),
    [(None, False), ("simulate", False), ("replay", False), ("record", False), ("live", True)],
)
def test_write_back_tests_run_only_on_explicit_live_with_a_spec(monkeypatch, env_value, runs):
    # Arrange: ``record`` reads like ``live`` but must never write.
    if env_value is None:
        monkeypatch.delenv(MODE_ENV, raising=False)
    else:
        monkeypatch.setenv(MODE_ENV, env_value)

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        try:
            _WriteBackWithSpec._skip_if_simulate_mode()  # pylint: disable=protected-access
            skipped = False
        except pytest.skip.Exception:
            skipped = True

    # Assert
    assert skipped is not runs


@pytest.mark.parametrize("env_value", [None, "record", "live"])
def test_write_back_tests_always_run_without_a_spec(monkeypatch, env_value):
    # Arrange
    if env_value is None:
        monkeypatch.delenv(MODE_ENV, raising=False)
    else:
        monkeypatch.setenv(MODE_ENV, env_value)

    # Act / Assert: no simulator, so the real source is used in every mode.
    _WriteBackWithoutSpec._skip_if_simulate_mode()  # pylint: disable=protected-access
