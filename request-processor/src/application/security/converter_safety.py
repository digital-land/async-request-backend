"""
Assert the installed digital-land converter still disables the GDAL drivers
that could read other files or reach the network.

The defence against pointer files (VRT and similar) that make GDAL open another
data source lives entirely in digital-land's gdal_env: GDAL_SKIP drops those
drivers, and a dead-port proxy blocks any network fetch. digital-land is
installed unpinned from its main branch, so an upstream change, a refactor, or
a build from an older image could remove those flags, and nothing else in the
worker would catch it.

assert_converter_hardening() is called at worker startup so a converter without
the flags fails to start, rather than silently reopening the file-read and
credential-exfil paths.
"""

from packaging.version import Version

# Drivers that open another file or URL named inside the input, or fetch over
# the network. A pointer file is only dangerous if one of these is available,
# so each must stay in the converter's GDAL_SKIP list.
REQUIRED_SKIPPED_DRIVERS = frozenset(
    {"OGR_VRT", "WFS", "OAPIF", "OGCAPI", "HTTP", "GMLAS", "GDALG"}
)


class ConverterHardeningError(RuntimeError):
    """The installed converter does not disable the unsafe GDAL drivers."""


def assert_converter_hardening():
    """
    Raise ConverterHardeningError unless the installed digital-land converter
    skips the unsafe GDAL drivers and blocks GDAL's network access.
    """
    try:
        from digital_land.phase.convert import gdal_env
    except ImportError as e:
        raise ConverterHardeningError(
            "digital-land converter does not expose gdal_env; the GDAL driver "
            "safety is missing"
        ) from e

    # GDAL_SKIP does not depend on the version; pass a representative one.
    env = gdal_env(Version("3.13.0"))
    skipped = {name for name in env.get("GDAL_SKIP", "").split(",") if name}
    missing = REQUIRED_SKIPPED_DRIVERS - skipped
    if missing:
        raise ConverterHardeningError(
            "converter GDAL_SKIP is missing unsafe drivers: "
            f"{', '.join(sorted(missing))}"
        )

    for key in ("GDAL_HTTP_PROXY", "GDAL_HTTPS_PROXY"):
        if not env.get(key):
            raise ConverterHardeningError(
                f"converter does not set {key}, so GDAL network access is not blocked"
            )
