import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from check_content_evidence import check
from install_content_filter_panel import install, shows_metric


class RolloutTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.folder = Path(scratch.name)

    def test_panel_preserves_customizations_makes_backup_and_is_idempotent(self):
        release = ROOT / "monitoring/grafana/provisioning/dashboards/m3-production.json"
        live = self.folder / "dashboard.json"
        backup = self.folder / "backups"
        prior = {"uid": "m3-production", "title": "Our changes", "refresh": "10s", "panels": [
            {"id": 24, "title": "Custom", "gridPos": {"y": 90, "h": 10}, "panels": [
                {"id": 89, "targets": [{"expr": "up"}]}]}]}
        original = json.dumps(prior, indent=4).replace("\n", "\r\n").encode()
        live.write_bytes(original)
        install(live, release, backup)
        result = json.loads(live.read_bytes())
        panel = result["panels"].pop()
        self.assertEqual(result, prior)
        self.assertTrue(shows_metric(panel))
        self.assertEqual((panel["id"], panel["gridPos"]["y"]), (90, 100))
        saved, = backup.iterdir()
        self.assertEqual(saved.read_bytes(), original)
        installed = live.read_bytes()
        install(live, release, backup)
        self.assertEqual(live.read_bytes(), installed)
        self.assertEqual(list(backup.iterdir()), [saved])

    def test_permanent_capture_requires_policy_and_ordinary_traffic_from_the_new_slots(self):
        snapshot = self.folder / "ratings.csv"
        snapshot.write_bytes(b"test")
        policy = {"id": "us-age-v1", "ratings_version": "sha256:"+hashlib.sha256(b"test").hexdigest()}
        def write(name, obj):
            (self.folder / name).write_text(json.dumps(obj))
        def slot(port, ranking):
            write(f"model-{port}.json", {"status": "ready", "ranking": ranking, "versions": {"serving": str(port)}})
        slot(8083, {"age_policy": {"under_18_or_unknown": "curated_pg"}})
        slot(8084, {"content_policy": policy})
        with self.assertRaisesRegex(ValueError, "8083"):
            check(self.folder, snapshot, slots_only=True)
        slot(8083, {"content_policy": policy})
        check(self.folder, snapshot, slots_only=True)
        (self.folder / "slot-starts.txt").write_text("2026-12-02T18:00:00.005017991Z\n2026-12-02T18:01:00.001782305Z\n")
        good = {"methods": {"ease": 2000}, "serving_versions": {"8083": 2000}, "statuses": {"200": 2000},
                "unreadable": 0, "first_utc": "2026-12-02T18:01:03.924138+00:00"}
        for changes in [{"serving_versions": {"old": 2000}}, {"methods": {"curated_pg": 41}},
                        {"first_utc": "2026-12-02T17:59:03+00:00"}, {"serving_versions": {}}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                write("safety.json", {**good, **changes})
                check(self.folder, snapshot)
        write("safety.json", good)
        check(self.folder, snapshot)
