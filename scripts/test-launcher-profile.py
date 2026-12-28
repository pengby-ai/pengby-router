#!/usr/bin/env python3
"""Validate profile selection without reading real credentials or compiling."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

LAUNCHER = Path(__file__).resolve().parent / "run-stackforward"


class LauncherProfileTests(unittest.TestCase):
    def check_profile(self, profile, expected, secrets_from="env", failure=2, prefix="PENGBY_"):
        with tempfile.TemporaryDirectory(prefix="router-launcher-test-") as tmp:
            root = Path(tmp).resolve()
            scripts = root / "scripts"
            scripts.mkdir()
            launcher = scripts / "run-stackforward"
            launcher.write_text(LAUNCHER.read_text())
            secrets = root / "fixture.yml"
            secrets.write_text("fixture: true\n")
            # Fixture values only. The launcher's credential behavior is unchanged.
            dotenv = f"{prefix}ROUTER_KEY=fixture-key\n{prefix}UI_USERNAME=fixture-user\n{prefix}UI_PASSWORD=fixture-password\n"
            if secrets_from == "dotenv":
                dotenv += f"{prefix}STACKFORWARD_SECRETS={secrets}\n"
            (root / ".env").write_text(dotenv)
            stub = '''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
name = Path(sys.argv[0]).name
if name == 'ruby' and sys.argv[1] == '-rsecurerandom':
    sys.exit(0)
Path(os.environ['LAUNCHER_TEST_RECORD'] + '-' + name).write_text(json.dumps(sys.argv[1:]))
Path(os.environ['LAUNCHER_TEST_RECORD'] + '-environment').write_text(json.dumps(
    {name: value for name, value in os.environ.items() if name.startswith('PENGBY_')}))
'''
            for name in ("cargo", "ruby"):
                path = scripts / name
                path.write_text(stub)
                path.chmod(0o755)
            env = {name: value for name, value in os.environ.items() if not name.startswith(("PENGBY_", "HAARNESS_"))}
            env["PATH"] = str(scripts) + os.pathsep + env["PATH"]
            if secrets_from == "env":
                env[f"{prefix}STACKFORWARD_SECRETS"] = str(secrets)
            env["LAUNCHER_TEST_RECORD"] = str(root / "record")
            if profile is not None:
                env[f"{prefix}ROUTER_PROFILE"] = profile
            result = subprocess.run(["zsh", str(launcher), "--port", "9191", "--set", "web_ui.enabled=false"], env=env, capture_output=True, text=True)
            if expected is None:
                self.assertEqual(result.returncode, failure)
                self.assertFalse((root / "record-cargo").exists())
                self.assertFalse((root / "record-ruby").exists())
                return
            self.assertEqual(result.returncode, 0, result.stderr)
            cargo = json.loads((root / "record-cargo").read_text())
            self.assertEqual(cargo, ["build", "--profile", profile or "release", "--bin", "pengby-router", "--quiet"])
            ruby = json.loads((root / "record-ruby").read_text())
            self.assertEqual(ruby[1], str(secrets))
            self.assertEqual(ruby[2], str(root / "target" / expected / "pengby-router"))
            environment = json.loads((root / "record-environment").read_text())
            self.assertEqual(
                [environment[f"PENGBY_{name}"] for name in ("ROUTER_KEY", "UI_USERNAME", "UI_PASSWORD")],
                ["fixture-key", "fixture-user", "fixture-password"],
            )
            self.assertEqual(ruby[-4:], ["--port", "9191", "--set", "web_ui.enabled=false"])

    def test_default_release(self):
        self.check_profile(None, "release")

    def test_development(self):
        self.check_profile("dev", "debug")

    def test_debugger(self):
        self.check_profile("debugger", "debugger")

    def test_invalid_profile(self):
        self.check_profile("../../other", None)

    def test_secrets_path_from_dotenv(self):
        self.check_profile(None, "release", secrets_from="dotenv")

    def test_former_names(self):
        """An environment and a .env from when this was Haarness Router go on working."""
        self.check_profile("dev", "debug", prefix="HAARNESS_")
        self.check_profile(None, "release", secrets_from="dotenv", prefix="HAARNESS_")

    def test_secrets_path_required(self):
        self.check_profile(None, None, secrets_from=None, failure=1)


if __name__ == "__main__":
    unittest.main()
