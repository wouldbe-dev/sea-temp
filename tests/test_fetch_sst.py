"""fetch_sst.py のテスト（通信なし・標準ライブラリのみ）。実行: python -m unittest discover -s tests"""
import contextlib
import io
import os
import sys
import tempfile
import unittest
from datetime import date, timedelta
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
import fetch_sst as f  # noqa: E402

PLANT = {"id": "x", "name": "X", "lat": 35.12, "lon": 140.12}
OTHER = {"id": "y", "name": "Y", "lat": 36.12, "lon": 140.12}
CELL = (35.125, 140.125)
YESTERDAY = date.today() - timedelta(days=1)


def days(start, end, value):
    return [[(start + timedelta(days=i)).isoformat(), value] for i in range((end - start).days + 1)]


def server(value, cell=None, down=lambda start, lat, source: False):
    """ERDDAP の代わり。down が True を返す要求は 503 で失敗させる。"""
    def fetch(lat, lon, start, end, source, **_):
        if down(start, lat, source):
            raise RuntimeError("HTTP 503")
        c = cell or (lat, lon)
        return days(date.fromisoformat(start), min(date.fromisoformat(end), YESTERDAY), value), "e", c[0], c[1]
    return fetch


def middle_down(start, lat, source):
    return "2003-06-01" <= start < "2025-01-01"


class Base(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for name, value in {
            "DATA_DIR": tmp.name,
            "MANIFEST_PATH": os.path.join(tmp.name, "manifest.json"),
            "log": lambda *_: None,
            "probe_and_prioritize_endpoints": lambda *_: None,
            "load_plants": lambda: [PLANT, OTHER],
            "open_text": mock.Mock(side_effect=OSError("offline")),
        }.items():
            p = mock.patch.object(f, name, value)
            p.start()
            self.addCleanup(p.stop)
        p = mock.patch.object(f.time, "sleep", lambda *_: None)
        p.start()
        self.addCleanup(p.stop)

    def seed(self, source="mur", plant=PLANT, cell=CELL, value=20.0):
        start = date.fromisoformat(f.DATA_SOURCES[source]["dataset_start"])
        records = dict(days(start, YESTERDAY, value))
        f.save_split_series(source, plant, records, cell[0], cell[1], "e")
        return len(records)

    def load(self, source="mur", plant=PLANT):
        return f.load_existing_series(source, plant, ignore_override=True)

    def update(self, fetch, source="mur", plant=PLANT, **kw):
        with mock.patch.object(f, "fetch_chunk", fetch):
            return f.update_one(source, plant, delay=0, **kw)


class UpdateTest(Base):
    def test_all_servers_down_is_failure_and_keeps_data(self):
        n = self.seed()
        ok, _, _ = self.update(server(1.0, down=lambda *_: True))
        self.assertFalse(ok)
        self.assertEqual(len(self.load()[0]), n)

    def test_daily_update_succeeds(self):
        self.seed()
        self.assertEqual(self.update(server(21.0, CELL)), (True, True, False))

    def test_partial_full_refetch_keeps_unfetched_days(self):
        n = self.seed()
        ok, _, _ = self.update(server(22.0, CELL, middle_down), force_full=True)
        records = self.load()[0]
        self.assertFalse(ok)
        self.assertEqual(len(records), n)
        self.assertEqual((records["2002-07-01"], records["2010-01-01"]), (22.0, 20.0))

    def test_grid_point_change_switches_only_when_complete(self):
        self.seed("oisst")
        plant = {**PLANT, "gridPoint": {"oisst": [35.125, 140.625]}}
        ok, _, _ = self.update(server(5.0, down=lambda s, *_: "1990" < s < "2020"), "oisst", plant)
        self.assertFalse(ok)
        self.assertEqual(self.load("oisst", plant)[2], 140.125)
        ok, _, _ = self.update(server(5.0), "oisst", plant)
        records, _, lon, _ = self.load("oisst", plant)
        self.assertTrue(ok)
        self.assertEqual((lon, set(records.values())), (140.625, {5.0}))


class MainTest(Base):
    def run_main(self, fetch):
        for source in f.DATA_SOURCES:
            for plant in (PLANT, OTHER):
                self.seed(source, plant, (plant["lat"], plant["lon"]))
        out, code = io.StringIO(), 0
        with mock.patch.object(f, "fetch_chunk", fetch), mock.patch.object(sys, "argv", ["x", "--delay", "0"]):
            with contextlib.redirect_stdout(out):
                try:
                    f.main()
                except SystemExit as e:
                    code = e.code
        return code, out.getvalue()

    def test_healthy_run(self):
        code, out = self.run_main(server(20.5))
        self.assertEqual(code, 0)
        self.assertNotIn("::", out)

    def test_one_source_down_fails_run(self):
        code, out = self.run_main(server(20.5, down=lambda s, lat, src: src["sst_var"] == "analysed_sst"))
        self.assertEqual(code, 1)
        self.assertEqual(out.count("::error"), 1)

    def test_one_plant_down_only_warns(self):
        code, out = self.run_main(server(20.5, down=lambda s, lat, src: lat > 36))
        self.assertEqual(code, 0)
        self.assertIn("::warning", out)


class GapFillTest(Base):
    ASCII = (
        "Dataset {\n} x.nc;\n-----\nsst.sst[3][1][1]\n[0][0], 12.889999\n[1][0], 13.009999\n[2][0], -9.96921E36\n\n"
        "sst.time[3]\n70870.0, 70871.0, 70872.0\n\nsst.lat[1]\n{lat}\n\nsst.lon[1]\n140.125\n\n"
    )

    def fill(self, lat):
        records = {"1994-01-13": 1.0, "1994-01-14": 1.0, "1994-01-17": 1.0}
        replies = ["Float64 time[time = 365];", self.ASCII.replace("{lat}", str(lat))]
        with mock.patch.object(f, "open_text", side_effect=replies), mock.patch.object(f, "_OPENDAP_CACHE", {}):
            return f.fill_missing_days("oisst", PLANT, records, *CELL, date.today())

    def test_fills_only_missing_days(self):
        # 14日は既存値を上書きせず、16日は欠測値なので補完しない
        self.assertEqual(self.fill(35.125), {"1994-01-15": 13.01})

    def test_rejects_other_cell(self):
        self.assertEqual(self.fill(35.375), {})


class SummaryTest(unittest.TestCase):
    def test_climatology_uses_base_period_and_ignores_suspect_values(self):
        records = dict(days(date(1981, 9, 1), date(1990, 12, 31), 50.0))
        records.update(days(date(1991, 1, 1), date(2020, 12, 31), 10.0))
        records.update(days(date(2021, 1, 1), date(2026, 6, 30), 12.0))
        records["2005-06-30"] = -1.8
        s = f.compute_summary_stats(records, (1991, 2020))
        self.assertEqual((s["climatology"], s["anomaly"], s["climPeriod"]), (10.0, 2.0, "1991-2020"))


if __name__ == "__main__":
    unittest.main()
