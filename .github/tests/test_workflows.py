import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest


ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"


def workflow(name):
    return (WORKFLOWS / name).read_text()


def first_shell_script(content):
    match = re.search(r"^        run: \|\n((?:          .*\n|\n)+)", content, re.MULTILINE)
    if not match:
        raise AssertionError("shell script not found")
    return textwrap.dedent(match.group(1))


class WorkflowSecurityTest(unittest.TestCase):
    def test_external_actions_are_pinned(self):
        for path in (ROOT / ".github").rglob("*.yaml"):
            for line in path.read_text().splitlines():
                if not re.match(r"\s*uses:\s*", line):
                    continue
                ref = line.split("uses:", 1)[1].strip()
                if ref.startswith("./"):
                    continue
                self.assertRegex(ref, r"^[^@\s]+@[0-9a-f]{40} # v[0-9]", str(path))

    def test_pr_build_has_no_privileged_credentials(self):
        content = workflow("github-pr.yaml")
        self.assertIn("persist-credentials: false", content)
        self.assertNotIn("secrets.", content)
        self.assertNotIn("id-token: write", content)
        self.assertNotIn("aws-and-ecr-login", content)
        self.assertIn("./gradlew build buildDocker", content)

    def test_release_jobs_require_main_and_environment(self):
        for name in ("github-main.yaml", "github-publish.yaml", "github-e2e-logs.yaml"):
            content = workflow(name)
            self.assertIn("if: github.ref == 'refs/heads/main'", content, name)
            self.assertIn("environment: release", content, name)

    def test_publish_dispatch_values_do_not_expand_in_shell(self):
        content = workflow("github-publish.yaml")
        step = content.split('- name: "Create Next Version Commit"', 1)[1]
        script = first_shell_script(step)
        self.assertNotIn("${{", script)
        self.assertIn('"-Prelease.incrementer=$INCREMENT"', script)
        self.assertIn('":$MODULE:markNextVersion"', script)

    def test_reusable_e2e_is_guarded_and_validates_inputs(self):
        content = workflow("github-e2e.yaml")
        self.assertIn("if: github.ref == 'refs/heads/main'", content)
        self.assertIn("environment: release", content)
        self.assertNotIn("id-token: write", content)
        self.assertNotIn("contents: write", content)
        script = first_shell_script(content)
        for backend, test_type, duration, expected in [
            ("scylla", "regression", "0.5", 0),
            ("mongo", "regression", "0.5", 1),
            ("scylla", "../async", "0.5", 1),
            ("scylla", "async", "1;false", 1),
        ]:
            with self.subTest(backend=backend, test_type=test_type, duration=duration):
                result = subprocess.run(["bash", "-e", "-c", script], env={
                    **os.environ, "BACKEND": backend, "TEST_TYPE": test_type,
                    "TEST_DURATION": duration,
                }, capture_output=True)
                self.assertEqual(expected, result.returncode, result.stderr)
        for name in ("github-e2e-manual.yaml", "github-e2e-nightly.yaml"):
            caller = workflow(name)
            self.assertNotIn("secrets: inherit", caller)
            self.assertNotIn("id-token: write", caller)

    def test_log_request_quotes_and_validates_values(self):
        content = workflow("github-e2e-logs.yaml")
        script = first_shell_script(content)
        self.assertNotIn("${{", script)
        with tempfile.TemporaryDirectory() as tmp:
            curl = Path(tmp) / "curl"
            curl.write_text("#!/bin/sh\nprintf '%s\\n' \"$@\"\n")
            curl.chmod(0o755)
            base = {**os.environ, "PATH": tmp + ":" + os.environ["PATH"],
                    "TENANT": "responsive", "USERNAME": "u", "PASSWORD": "p",
                    "SESSION_ID": "be099.0", "INPUT_HASH": "-123", "VTIME": "45.5",
                    "EMAIL_RECIPIENT": "test@example.invalid"}
            valid = subprocess.run(["bash", "-e", "-c", script], env=base,
                                   text=True, capture_output=True)
            self.assertEqual(0, valid.returncode, valid.stderr)
            self.assertIn('"antithesis.debugging.session_id": "be099.0"', valid.stdout)
            marker = Path(tmp) / "marker"
            invalid = subprocess.run(["bash", "-e", "-c", script],
                                     env={**base, "SESSION_ID": f"$(touch {marker})"},
                                     capture_output=True)
            self.assertNotEqual(0, invalid.returncode)
            self.assertFalse(marker.exists())

    def test_gradle_distribution_has_sha256_checksum(self):
        properties = (ROOT / "gradle" / "wrapper" / "gradle-wrapper.properties").read_text()
        checksums = re.findall(r"^distributionSha256Sum=([0-9a-f]{64})$", properties, re.MULTILINE)
        self.assertEqual(1, len(checksums), "Expected one Gradle distribution SHA-256")

    def test_gradle_wrapper_validation_precedes_gradle(self):
        for name in ("github-pr.yaml", "github-main.yaml", "github-publish.yaml", "github-e2e.yaml"):
            content = workflow(name)
            validation = content.find("gradle/actions/wrapper-validation@")
            build = content.find("gradle/gradle-build-action@")
            self.assertGreaterEqual(validation, 0, name)
            self.assertGreaterEqual(build, 0, name)
            self.assertLess(validation, build, name)

    def test_push_token_is_scoped_to_push_steps(self):
        for name in ("github-main.yaml", "github-publish.yaml"):
            content = workflow(name)
            main_checkout = content.split('- name: "Checkout"', 1)[1].split("- name:", 1)[0]
            self.assertIn("persist-credentials: false", main_checkout, name)
            self.assertNotIn("TOOLS_GHA_TOKEN", main_checkout, name)
            sindri_checkout = content.split('- name: "Checkout sindri"', 1)[1].split("- name:", 1)[0]
            self.assertIn("persist-credentials: false", sindri_checkout, name)
            for build_step in ("Gradle Build", "Publish To S3", "Run Smoke Test"):
                if f'- name: "{build_step}' in content:
                    step = content.split(f'- name: "{build_step}', 1)[1].split("- name:", 1)[0]
                    self.assertNotIn("TOOLS_GHA_TOKEN", step, build_step)
        self.assertIn("TOOLS_GHA_TOKEN", workflow("github-main.yaml"))

    def test_git_push_credentials_action_enables_and_disables(self):
        action = (ROOT / ".github" / "actions" / "git-push-credentials" / "action.yaml").read_text()
        script = textwrap.dedent(re.search(r"run: \|\n((?:        .*\n)+)", action).group(1))
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["git", "init", "-q", tmp], check=True)

            def run(mode, token=""):
                return subprocess.run(["bash", "-e", "-c", script], capture_output=True, text=True,
                                      env={**os.environ, "MODE": mode, "GIT_PUSH_TOKEN": token,
                                           "REPO_PATH": tmp})

            def configured():
                return subprocess.run(
                    ["git", "-C", tmp, "config", "--local", "--get-all",
                     "http.https://github.com/.extraheader"], capture_output=True, text=True).stdout

            self.assertNotEqual(0, run("enable").returncode)
            self.assertEqual(0, run("enable", "secret-token").returncode)
            self.assertIn("AUTHORIZATION: basic", configured())
            self.assertNotEqual(0, run("bogus").returncode)
            self.assertEqual(0, run("disable").returncode)
            self.assertEqual("", configured())

    def test_publishing_requires_signing_and_refuses_overwrite(self):
        build_logic = (ROOT / "buildSrc" / "src" / "main" / "kotlin"
                       / "responsive.java-common-conventions.gradle.kts").read_text()
        self.assertIn("Refusing to publish unsigned artifacts", build_logic)
        self.assertIn("Refusing to overwrite released artifacts", build_logic)
        self.assertNotIn('?: return@signing', build_logic)
        self.assertIn("SIGNING_KEY", workflow("github-main.yaml").split("Publish To S3", 1)[1]
                      .split("- name:", 1)[0])


if __name__ == "__main__":
    unittest.main()
