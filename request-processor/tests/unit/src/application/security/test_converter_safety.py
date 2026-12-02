import pytest

import digital_land.phase.convert as convert
from application.security.converter_safety import (
    ConverterHardeningError,
    REQUIRED_SKIPPED_DRIVERS,
    assert_converter_hardening,
)


def test_installed_converter_is_hardened():
    # The real, installed digital-land converter must pass.
    assert_converter_hardening()


def _env(skip=None, proxy="http://127.0.0.1:9"):
    env = {}
    if skip is not None:
        env["GDAL_SKIP"] = ",".join(skip)
    if proxy is not None:
        env["GDAL_HTTP_PROXY"] = proxy
        env["GDAL_HTTPS_PROXY"] = proxy
    return env


def test_rejects_when_an_unsafe_driver_is_not_skipped(monkeypatch):
    without_vrt = REQUIRED_SKIPPED_DRIVERS - {"OGR_VRT"}
    monkeypatch.setattr(convert, "gdal_env", lambda version: _env(skip=without_vrt))
    with pytest.raises(ConverterHardeningError, match="OGR_VRT"):
        assert_converter_hardening()


def test_rejects_when_skip_list_is_empty(monkeypatch):
    monkeypatch.setattr(convert, "gdal_env", lambda version: _env(skip=[]))
    with pytest.raises(ConverterHardeningError, match="missing unsafe drivers"):
        assert_converter_hardening()


@pytest.mark.parametrize("missing", ["GDAL_HTTP_PROXY", "GDAL_HTTPS_PROXY"])
def test_rejects_when_network_proxy_is_not_set(monkeypatch, missing):
    def gdal_env(version):
        env = _env(skip=REQUIRED_SKIPPED_DRIVERS)
        del env[missing]
        return env

    monkeypatch.setattr(convert, "gdal_env", gdal_env)
    with pytest.raises(ConverterHardeningError, match=missing):
        assert_converter_hardening()
