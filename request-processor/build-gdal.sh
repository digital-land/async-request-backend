#!/bin/sh
# Exit on install failure so a successful cleanup cannot mask an incomplete /stage.
set -eu

version=3.13.3
sha256=5e0c388d83da2d686cc00a40272882432cdb54edff43d4af173e532844a0a0ea

cd /tmp
curl -fsSLo gdal.tar.gz "https://download.osgeo.org/gdal/$version/gdal-$version.tar.gz"
echo "$sha256  gdal.tar.gz" | sha256sum -c -
tar -xzf gdal.tar.gz

cmake -S "gdal-$version" -B build -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr/local -DCMAKE_INSTALL_LIBDIR=lib \
    -DBUILD_TESTING=OFF -DBUILD_PYTHON_BINDINGS=OFF
cmake --build build --parallel 2
DESTDIR=/stage cmake --install build
# Keep the source and compiler intermediates out of the exported build cache.
rm -rf build "gdal-$version" gdal.tar.gz
