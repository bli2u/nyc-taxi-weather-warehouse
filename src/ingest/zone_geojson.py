import csv
import hashlib
import io
import json
import os
import zipfile
from pathlib import Path

import shapefile
from pyproj import CRS, Transformer


ROOT = Path("/lake/bronze/zones")
MAPS = Path("/maps")


def transform_coordinates(value, transformer):
    if isinstance(value[0], (int, float)):
        lon, lat = transformer.transform(value[0], value[1])
        return [lon, lat]
    return [transform_coordinates(item, transformer) for item in value]


def main():
    pointer = json.loads((ROOT / "published.json").read_text())
    version_dir = Path(pointer["path"])

    with (version_dir / "lookup.csv").open(
        newline="", encoding="utf-8-sig"
    ) as stream:
        lookup = {
            int(row["LocationID"]): row
            for row in csv.DictReader(stream)
        }

    with zipfile.ZipFile(version_dir / "boundaries.zip") as archive:
        names = archive.namelist()
        files = {
            extension: next(
                name for name in names if name.lower().endswith(extension)
            )
            for extension in (".shp", ".shx", ".dbf", ".prj")
        }
        source_crs = CRS.from_wkt(
            archive.read(files[".prj"]).decode("utf-8")
        )
        transformer = Transformer.from_crs(
            source_crs, CRS.from_epsg(4326), always_xy=True
        )
        reader = shapefile.Reader(
            shp=io.BytesIO(archive.read(files[".shp"])),
            shx=io.BytesIO(archive.read(files[".shx"])),
            dbf=io.BytesIO(archive.read(files[".dbf"])),
        )

        features = []
        seen = set()
        for item in reader.iterShapeRecords():
            attributes = item.record.as_dict()
            zone_id = int(attributes["LocationID"])
            if zone_id in seen or zone_id not in lookup:
                raise ValueError(f"Duplicate or unknown zone: {zone_id}")
            seen.add(zone_id)
            geometry = item.shape.__geo_interface__
            geometry["coordinates"] = transform_coordinates(
                geometry["coordinates"], transformer
            )
            features.append({
                "type": "Feature",
                "properties": {
                    "LocationID": zone_id,
                    "Zone": lookup[zone_id]["Zone"],
                    "Borough": lookup[zone_id]["Borough"],
                },
                "geometry": geometry,
            })

    if not features:
        raise ValueError("No map features found")

    output = {"type": "FeatureCollection", "features": features}
    version_file = version_dir / "boundaries.geojson"
    temporary = version_dir / "boundaries.geojson.tmp"
    temporary.write_text(json.dumps(output, separators=(",", ":")))
    os.replace(temporary, version_file)

    MAPS.mkdir(parents=True, exist_ok=True)
    map_temp = MAPS / "zones.geojson.tmp"
    map_temp.write_bytes(version_file.read_bytes())
    os.replace(map_temp, MAPS / "zones.geojson")

    digest = hashlib.sha256(version_file.read_bytes()).hexdigest()
    print(f"SOURCE_CRS={source_crs.to_authority() or source_crs.name}")
    print("TARGET_CRS=EPSG:4326")
    print(f"GEOJSON_FEATURES={len(features)}")
    print(f"UNMAPPABLE_LOOKUP_IDS={sorted(set(lookup) - seen)}")
    print(f"GEOJSON_SHA256={digest}")
    print(f"GEOJSON_BYTES={version_file.stat().st_size}")


if __name__ == "__main__":
    main()
