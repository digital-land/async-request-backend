"""Assert the installed digital-land converter still disables the unsafe GDAL
drivers, so a VRT or similar pointer file cannot read other files or the network.
See https://github.com/digital-land/pipeline convert.gdal_env."""

from packaging.version import Version

REQUIRED_SKIPPED_DRIVERS = frozenset(
    {"OGR_VRT", "WFS", "OAPIF", "OGCAPI", "HTTP", "GMLAS", "GDALG"}
)


class ConverterHardeningError(RuntimeError):
    """The installed converter does not disable the unsafe GDAL drivers."""


def assert_converter_hardening():
    """Raise ConverterHardeningError unless the converter skips the unsafe GDAL
    drivers and blocks GDAL's network access. Called at worker startup."""
    try:
        from digital_land.phase.convert import gdal_env
    except ImportError as e:
        raise ConverterHardeningError("converter does not expose gdal_env") from e

    env = gdal_env(Version("3.13.0"))
    missing = REQUIRED_SKIPPED_DRIVERS - set(env.get("GDAL_SKIP", "").split(","))
    if missing:
        raise ConverterHardeningError(
            f"GDAL_SKIP is missing: {', '.join(sorted(missing))}"
        )
    for key in ("GDAL_HTTP_PROXY", "GDAL_HTTPS_PROXY"):
        if not env.get(key):
            raise ConverterHardeningError(f"converter does not set {key}")
