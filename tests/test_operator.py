import json
import tempfile
import unittest
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import patch

import main
from source import archive


class Blob:
    def __init__(self):
        self.files = {}

    def get_blob_client(self, key):
        self.key = key
        return self

    def upload_blob(self, stream, **options):
        self.files[self.key] = stream.read()

    def download_blob(self, key):
        self.key = key
        return self

    def readinto(self, out):
        return out.write(self.files[self.key])


class OperatorChecks(unittest.TestCase):
    def test_backup_rebuild_restore(self):
        storage = Blob()
        sdk_errors = SimpleNamespace(ResourceExistsError=FileExistsError)
        with tempfile.TemporaryDirectory() as tmp, patch.object(archive, "bucket", return_value=storage), \
                patch.dict("sys.modules", {"azure.core.exceptions": sdk_errors}):
            root = Path(tmp)
            events = [json.dumps({"symbol": archive.SYMBOL, "trade": {"i": i}}).encode() for i in (1, 2)]
            name = archive.save(iter(events), root)
            local = archive.download(name, root / "historical-data")
            storage.files.clear()
            archive.upload(local, name)
            restored = archive.download(name, root / "new")
            self.assertEqual(list(archive.records(restored)), events)
            local.write_bytes(b"incomplete")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                archive.upload(local, name)

    def test_replay_pipeline_order_and_version(self):
        from contextlib import nullcontext
        from types import SimpleNamespace
        name = "a" * 64 + ".jsonl.gz"
        with patch.dict("os.environ", {"ARM_SUBSCRIPTION_ID": "test"}), patch.object(main.cluster, "az", return_value="test"), patch.object(main.cluster, "connected", return_value=nullcontext()), patch.object(main.cluster, "kube", return_value="revision"), patch.object(main.cluster, "run_job") as run:
            main.execute(SimpleNamespace(action="replay", file=name))
        self.assertEqual([c.args for c in run.call_args_list], [
            ("producer", ["replay", name], "revision"), *[(x, [], "revision") for x in main.LAYERS]])

    def test_replay_uses_no_live_secret(self):
        spec = main.cluster.job_spec("producer", ["replay", "sample"], "version")
        self.assertNotIn("alpaca-env", json.dumps(spec))
        self.assertIn("alpaca-env", json.dumps(main.cluster.job_spec("producer", ["live", "time"], "v")))

    def test_release_contains_runnable_pinned_templates(self):
        import base64
        import io
        import zipfile
        from unittest.mock import Mock
        cluster = main.cluster
        with patch.object(cluster, "kube"), patch.object(cluster, "apply") as apply:
            cluster.bundle()
        bundle, pointer = [entry.args[0] for entry in apply.call_args_list]
        version = pointer["data"]["bundle"]
        self.assertEqual(version, bundle["metadata"]["name"])
        data = bundle["binaryData"]
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(data["jobs.zip"]))) as modules:
            self.assertIn("gold/build.py", modules.namelist())
        for layer, args in [("producer", ["replay", "a" * 64 + ".jsonl.gz"]), ("bronze", [])]:
            response = {"metadata": {"uid": "test"}, "status": {"conditions": [
                {"type": "Complete", "status": "True"}]}}
            kube = Mock(side_effect=[data["jobs.json"], json.dumps(response), json.dumps(response), "", ""])
            with patch.object(cluster, "kube", kube):
                cluster.run_job(layer, args, version)
            obj = json.loads(kube.call_args_list[1].kwargs["data"])
            pod = obj["spec"]["template"]["spec"]
            self.assertEqual(pod["volumes"][0]["configMap"]["name"], version)
            command = pod["containers"][0]["command"]
            self.assertEqual(command[-1], args[-1] if args else "bronze")

    def test_shared_watcher_is_retained(self):
        watcher = main.watcher
        group = [{"type": "Microsoft.Network/networkWatchers", "location": "eastus", "id": "watcher"}]
        with patch.object(watcher, "exists", return_value=True), patch.object(watcher, "call", side_effect=[json.dumps(group), '[{"location":"eastus"}]']), patch.object(watcher, "az") as mutate:
            watcher.cleanup("eastus")
            mutate.assert_not_called()

    def test_watcher_cleanup_requires_no_input(self):
        watcher = main.watcher
        resources = [{"type": "Microsoft.Network/networkWatchers", "location": "eastus", "id": "watcher"}]
        with patch.object(watcher, "exists", return_value=True), patch.object(
                watcher, "call", side_effect=[json.dumps(resources), "[]", "[]", "[]", "[]"]), patch.object(
                watcher, "az") as mutate, patch("builtins.input", side_effect=AssertionError):
            watcher.cleanup("eastus")
        self.assertEqual([c.args for c in mutate.call_args_list], [
            ("resource", "delete", "--ids", "watcher"), ("group", "delete", "-n", "NetworkWatcherRG", "--yes")])
