import csv
import hashlib
import json
import os
import shutil
import tempfile
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import yaml


LAKE = Path("/lake")
ROOT = LAKE / "bronze" / "zones"
CONFIG = Path("/opt/airflow/project-config/sources.yml")


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url, destination):
    request = urllib.request.Request(
        url, headers={"User-Agent": "nyc-taxi-weather-warehouse/1.0"}
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        with destination.open("wb") as output:
            shutil.copyfileobj(response, output)
    if destination.stat().st_size == 0:
        raise ValueError(f"Empty download: {url}")


def main():
    sources = yaml.safe_load(CONFIG.read_text())["zones"]
    ROOT.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="zones-", dir=ROOT))
    work.chmod(0o755)
    try:
        lookup = work / "lookup.csv"
        boundaries = work / "boundaries.zip"
        download(sources["lookup_url"], lookup)
        download(sources["boundaries_url"], boundaries)

        with lookup.open(newline="", encoding="utf-8-sig") as stream:
            reader = csv.DictReader(stream)
            required = {"LocationID", "Borough", "Zone", "service_zone"}
            if not required.issubset(reader.fieldnames or []):
                raise ValueError(f"Missing CSV columns: {required - set(reader.fieldnames or [])}")
            ids = [int(row["LocationID"]) for row in reader]
        if not ids or len(ids) != len(set(ids)):
            raise ValueError("Lookup is empty or LocationID is duplicated")

        with zipfile.ZipFile(boundaries) as archive:
            if archive.testzip() is not None:
                raise ValueError("ZIP failed integrity check")
            members = archive.namelist()
            suffixes = {Path(name).suffix.lower() for name in members}
            if not {".shp", ".shx", ".dbf", ".prj"}.issubset(suffixes):
                raise ValueError(f"Missing shapefile parts: {suffixes}")

        lookup_hash = sha256(lookup)
        boundaries_hash = sha256(boundaries)
        version = hashlib.sha256(
            f"{lookup_hash}:{boundaries_hash}".encode()
        ).hexdigest()
        version_dir = ROOT / f"version={version}"

        manifest = {
            "version": version,
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
            "lookup": {
                "url": sources["lookup_url"],
                "sha256": lookup_hash,
                "bytes": lookup.stat().st_size,
                "rows": len(ids),
            },
            "boundaries": {
                "url": sources["boundaries_url"],
                "sha256": boundaries_hash,
                "bytes": boundaries.stat().st_size,
                "zip_members": members,
            },
        }
        (work / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        if version_dir.exists():
            if sha256(version_dir / "lookup.csv") != lookup_hash:
                raise ValueError("Existing version has a different lookup")
            if sha256(version_dir / "boundaries.zip") != boundaries_hash:
                raise ValueError("Existing version has different boundaries")
            shutil.rmtree(work)
        else:
            os.replace(work, version_dir)

        pointer = ROOT / "published.json.tmp"
        pointer.write_text(
            json.dumps({"version": version, "path": str(version_dir)}) + "\n"
        )
        os.replace(pointer, ROOT / "published.json")
        print(f"ZONE_VERSION={version}")
        print(f"LOOKUP_ROWS={len(ids)}")
        print(f"LOOKUP_SHA256={lookup_hash}")
        print(f"BOUNDARIES_SHA256={boundaries_hash}")
    finally:
        if work.exists():
            shutil.rmtree(work)


if __name__ == "__main__":
    main()
