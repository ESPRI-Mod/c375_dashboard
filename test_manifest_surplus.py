import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from manifest_esgpull import parse_manifest_url
from manifest_surplus import (
    db_surplus_rows,
    disk_surplus_paths,
    manifest_wanted,
)


SAMPLE = (
    "https://esgf.ceda.ac.uk/thredds/fileServer/esg_cmip6/CMIP6/DCPP/MOHC/"
    "HadGEM3-GC31-MM/dcppA-hindcast/s1960-r10i1p1f2/AERday/zg500/gn/"
    "v20200417/zg500_AERday_HadGEM3-GC31-MM_dcppA-hindcast_"
    "s1960-r10i1p1f2_gn_19601101-19601230.nc"
)
OTHER = (
    "https://esgf.bsc.es/thredds/fileServer/esg_dataroot/data/CMIP6/DCPP/"
    "EC-Earth-Consortium/EC-Earth3/dcppA-hindcast/s1960-r1i1p1f1/Amon/tas/"
    "gr/v20200101/tas_Amon_EC-Earth3_dcppA-hindcast_s1960-r1i1p1f1_gr_v20200101.nc"
)


def fake_file(**overrides):
    values = dict(
        url=SAMPLE,
        dataset_id=parse_manifest_url(SAMPLE).dataset_id,
        filename=Path(SAMPLE).name,
        local_path=os.path.join(*Path(SAMPLE).parts)[:0] or "",
        status=SimpleNamespace(name="Done"),
        sha="sha1",
        file_id="file_id_1",
        size=1024,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


class ManifestWantedTests(unittest.TestCase):
    def test_indexes_valid_urls_and_locations(self):
        records = [parse_manifest_url(SAMPLE), parse_manifest_url(OTHER)]
        urls, locations, identities = manifest_wanted(records)
        self.assertEqual(len(urls), 2)
        self.assertEqual(len(locations), 2)
        self.assertIn(("CMIP6/DCPP/MOHC/HadGEM3-GC31-MM/dcppA-hindcast/"
                       "s1960-r10i1p1f2/AERday/zg500/gn/v20200417",
                       Path(SAMPLE).name), locations)

    def test_skips_invalid_records(self):
        bad = parse_manifest_url("https://esgf..example/fileServer/x")
        self.assertIsNotNone(bad.error)
        urls, locations, identities = manifest_wanted([bad])
        self.assertEqual(urls, set())
        self.assertEqual(locations, set())
        self.assertEqual(identities, set())


class DbSurplusTests(unittest.TestCase):
    def test_wanted_url_kept(self):
        records = [parse_manifest_url(SAMPLE)]
        urls, _, identities = manifest_wanted(records)
        file = fake_file(url=SAMPLE)
        rows = db_surplus_rows([file], Path("/data"), urls, identities)
        self.assertEqual(rows, [])

    def test_http_url_matches_normalized_manifest(self):
        records = [parse_manifest_url(SAMPLE)]
        urls, _, identities = manifest_wanted(records)
        file = fake_file(url=SAMPLE.replace("https://", "http://", 1))
        rows = db_surplus_rows([file], Path("/data"), urls, identities)
        self.assertEqual(rows, [])

    def test_absent_url_is_surplus(self):
        records = [parse_manifest_url(SAMPLE)]
        urls, _, identities = manifest_wanted(records)
        file = fake_file(url=OTHER, filename=Path(OTHER).name)
        rows = db_surplus_rows([file], Path("/data"), urls, identities)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["kind"], "db")
        self.assertEqual(rows[0]["path"], "/data/" + Path(OTHER).name)
        self.assertEqual(rows[0]["note"], "")

    def test_replica_identity_flagged(self):
        records = [parse_manifest_url(SAMPLE)]
        urls, _, identities = manifest_wanted(records)
        replica = fake_file(url=OTHER, filename=Path(SAMPLE).name)
        rows = db_surplus_rows([replica], Path("/data"), urls, identities)
        self.assertEqual(rows[0]["note"], "identity matches a manifest URL (replica)")


class DiskSurplusTests(unittest.TestCase):
    def test_wanted_location_kept(self):
        records = [parse_manifest_url(SAMPLE)]
        _, locations, _ = manifest_wanted(records)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            drs = "CMIP6/DCPP/MOHC/HadGEM3-GC31-MM/dcppA-hindcast/" \
                  "s1960-r10i1p1f2/AERday/zg500/gn/v20200417"
            wanted = root / drs / Path(SAMPLE).name
            wanted.parent.mkdir(parents=True)
            wanted.write_text("data")
            stray = root / "CMIP6/DCPP/Other/other.nc"
            stray.parent.mkdir(parents=True)
            stray.write_text("stray")
            extra = disk_surplus_paths(root, locations)
            self.assertEqual(extra, [str(stray)])


if __name__ == "__main__":
    unittest.main()
