"""Tests for how the test harness resolves ``CONNECTOR_TEST_MODE``.

Pins the mode each value resolves to, with and without a simulator spec,
and whether the spec and corpus are handed to the simulator (which is
what makes a live run write the drift report). ``record`` is a
deprecated alias of ``live`` and must behave exactly like it.
"""

import warnings

import pytest

from databricks.labs.community_connector.source_simulator import (
    MODE_LIVE,
    MODE_REPLAY,
    MODE_SIMULATE,
)
from tests.unit.sources import test_suite
from tests.unit.sources.test_suite import LakeflowConnectTests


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
    monkeypatch.setattr(test_suite, "_RECORD_ALIAS_WARNED", False)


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
        monkeypatch.delenv("CONNECTOR_TEST_MODE", raising=False)
    else:
        monkeypatch.setenv("CONNECTOR_TEST_MODE", env_value)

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
    monkeypatch.setenv("CONNECTOR_TEST_MODE", env_value)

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
    monkeypatch.setenv("CONNECTOR_TEST_MODE", env_value)

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        kwargs = _WithoutSpec._resolve_mode_and_simulator_args()  # pylint: disable=protected-access

    # Assert
    assert kwargs["mode"] == MODE_LIVE
    assert "spec_path" not in kwargs


def test_simulate_default_passes_the_spec_without_a_cassette(monkeypatch):
    # Arrange
    monkeypatch.delenv("CONNECTOR_TEST_MODE", raising=False)

    # Act
    kwargs = _WithSpec._resolve_mode_and_simulator_args()  # pylint: disable=protected-access

    # Assert
    assert kwargs["mode"] == MODE_SIMULATE
    assert kwargs["spec_path"] == "spec.yaml"
    assert "cassette_path" not in kwargs


def test_record_warns_once_per_session(monkeypatch):
    # Arrange
    monkeypatch.setenv("CONNECTOR_TEST_MODE", "record")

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
    monkeypatch.setenv("CONNECTOR_TEST_MODE", "live")

    # Act
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        test_suite._resolve_env_mode_for_simulator("fake")  # pylint: disable=protected-access

    # Assert
    assert not [w for w in caught if issubclass(w.category, DeprecationWarning)]
