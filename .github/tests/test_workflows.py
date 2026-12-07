import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
ACTIONS = ROOT / ".github" / "actions"


def yaml_files(directory, recursive=False):
    paths = directory.rglob("*") if recursive else directory.glob("*")
    return (path for path in paths if path.is_file() and path.suffix in (".yml", ".yaml"))


def workflow(name):
    return (WORKFLOWS / name).read_text()


def action(name):
    return (ACTIONS / name / "action.yaml").read_text()


def step(content, name):
    return content.split(f'- name: "{name}"', 1)[1].split("- name:", 1)[0]


def first_shell_script(content):
    match = re.search(r"^        run: \|\n((?:          .*\n|\n)+)", content, re.MULTILINE)
    if not match:
        raise AssertionError("shell script not found")
    return textwrap.dedent(match.group(1))


def check_yaml_constructs(content, path):
    for line in content.splitlines():
        if re.match(r"^\s*(?:-\s+)?(?:'[^']*'|\"(?:[^\"\\]|\\.)*\")\s*:", line):
            raise AssertionError(f"Unsupported quoted YAML key in {path}: {line.strip()}")
        if (re.match(r"^\s*-\s+[{\[]", line)
                or re.match(r"^\s*(?:-\s+)?[\w-]+\s*:\s*[{\[]", line)
                or re.search(r"[{,]\s*(?:run|uses|['\"](?:run|uses)['\"])\s*:", line)):
            raise AssertionError(f"Unsupported flow collection in {path}: {line.strip()}")


def shell_scripts(content, path=""):
    check_yaml_constructs(content, path)
    lines = content.splitlines()
    for index, line in enumerate(lines):
        match = re.match(r"^([ ]*)(- +)?run[ \t]*:(?:[ \t]+(.*))?$", line)
        if not match:
            continue
        indent, dash, value = match.groups()
        value = (value or "").strip()
        block = []
        key_indent = len(indent) + len(dash or "")
        for following in lines[index + 1:]:
            if following.strip() and len(following) - len(following.lstrip()) <= key_indent:
                break
            block.append(following)
        first_value = value if value and not value.startswith("#") else next(
            (item.strip() for item in block if item.strip() and not item.lstrip().startswith("#")), "")
        if first_value.startswith(("*", "!", "&")):
            raise AssertionError(f"Unsupported run alias, tag or anchor in {path}: {first_value}")
        if value.startswith(("|", ">")):
            yield "\n".join(block)
            # Reject styles whose YAML semantics this lightweight scanner does not parse.
            if not re.fullmatch(r"\|(?:-)?(?:\s+#.*)?", value):
                raise AssertionError(f"Unsupported run block scalar {value!r} in {path}; use | or |-")
        else:
            yield "\n".join([value, *block])
            # Double-quoted YAML can encode expressions with escape sequences.
            if first_value.startswith('"'):
                raise AssertionError(f"Unsupported double-quoted run scalar in {path}")


class WorkflowScannerTest(unittest.TestCase):
    def test_yaml_files_includes_both_extensions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nested = root / "nested"
            nested.mkdir()
            for path in (root / "one.yml", root / "two.yaml", nested / "action.yml",
                         root / "ignored.txt"):
                path.touch()
            self.assertEqual({root / "one.yml", root / "two.yaml"}, set(yaml_files(root)))
            self.assertEqual({root / "one.yml", root / "two.yaml", nested / "action.yml"},
                             set(yaml_files(root, recursive=True)))

    def test_security_checks_scan_yml_workflows(self):
        publish = workflow("github-publish.yaml")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            workflows = root / ".github" / "workflows"
            workflows.mkdir(parents=True)
            (workflows / "github-publish.yaml").write_text(publish)
            (workflows / "evil.yml").write_text(textwrap.dedent("""\
                permissions:
                  contents: write
                jobs:
                  test:
                    steps:
                      - name: Checkout
                        uses: actions/checkout@f43a0e5ff2bd294095638e18286ca9a3d1956744 # v3.6.0
                        with:
                          persist-credentials: true
                      - uses: attacker/backdoor@main
                      - run: >-
                          echo ${{ github.event.pull_request.title }}
            """))
            checks = (
                ("test_external_actions_are_pinned", "attacker/backdoor@main"),
                ("test_workflows_use_read_only_permissions", "contents: read"),
                ("test_publish_dispatch_values_do_not_expand_in_shell", "github.event.pull_request.title"),
                ("test_push_token_is_scoped_to_push_steps", "persist-credentials: false"),
            )
            with patch.dict(globals(), ROOT=root, WORKFLOWS=workflows):
                for name, expected in checks:
                    with self.subTest(check=name):
                        with self.assertRaises(AssertionError) as failure:
                            getattr(WorkflowSecurityTest(name), name)()
                        self.assertIn(expected, str(failure.exception))

    def test_security_checks_reject_unsafe_yaml_constructs(self):
        publish = workflow("github-publish.yaml")
        expression = "${{ github.event.pull_request.title }}"
        shell_check = "test_publish_dispatch_values_do_not_expand_in_shell"
        action_check = "test_external_actions_are_pinned"
        permission_check = "test_workflows_use_read_only_permissions"
        cases = (
            ("empty run", f"- run:\n    echo {expression}", "", shell_check),
            ("plain continuation", f"- run: echo\n    {expression}", "", shell_check),
            ("quoted continuation", f'- run: "echo\n    {expression}"', "", shell_check),
            ("double quoted run", f'- "run": echo {expression}', "", shell_check),
            ("single quoted run", f"- 'run': echo {expression}", "", shell_check),
            ("flow run", f'- {{run: "echo {expression}"}}', "", shell_check),
            ("quoted uses", '- "uses": attacker/backdoor@main', "", action_check),
            ("single quoted uses", "- 'uses': attacker/backdoor@main", "", action_check),
            ("flow uses", '- {uses: attacker/backdoor@main}', "", action_check),
            ("run alias", '- run: *script', "", shell_check),
            ("run alias after comment", '- run: # comment\n    *script', "", shell_check),
            ("run tag", '- run: !script echo', "", shell_check),
            ("uses alias", '- uses: *action', "", action_check),
            ("uses tag", '- uses: !action attacker/backdoor@main', "", action_check),
            ("spaced write", '', 'permissions:\n  contents:  write', permission_check),
            ("quoted write", '', "permissions:\n  issues: 'write'", permission_check),
            ("escaped write", '', 'permissions:\n  issues: "wri\\u0074e"', permission_check),
            ("write all", '', 'permissions: write-all', permission_check),
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            workflows = root / ".github" / "workflows"
            workflows.mkdir(parents=True)
            (workflows / "github-publish.yaml").write_text(publish)
            example = workflows / "example.yml"
            with patch.dict(globals(), ROOT=root, WORKFLOWS=workflows):
                for label, step_content, permissions, check in cases:
                    with self.subTest(case=label):
                        example.write_text(
                            "permissions:\n  contents: read\njobs:\n  test:\n"
                            + textwrap.indent(permissions + "\n", "    ")
                            + "    steps:\n      - name: Checkout\n"
                            + "        uses: actions/checkout@f43a0e5ff2bd294095638e18286ca9a3d1956744 # v3.6.0\n"
                            + "        with:\n          persist-credentials: false\n"
                            + textwrap.indent(step_content + "\n", "      "))
                        with self.assertRaises(AssertionError) as failure:
                            getattr(WorkflowSecurityTest(check), check)()
                        self.assertIn("example.yml", str(failure.exception))

    def test_shell_scripts_reads_literal_blocks_and_list_steps(self):
        for style in ("|", "|-", "| # comment", "|- # comment"):
            with self.subTest(style=style):
                content = f"- run: {style}\n    echo safe\n  env:\n    KEY: value\n- run: echo next\n"
                self.assertEqual(["    echo safe", "echo next"], list(shell_scripts(content)))

    def test_shell_scripts_rejects_double_quoted_values(self):
        scripts = shell_scripts('run: "echo safe"', "example.yml")
        self.assertEqual('"echo safe"', next(scripts))
        with self.assertRaisesRegex(AssertionError, "double-quoted run scalar in example.yml"):
            next(scripts)

    def test_shell_scripts_rejects_other_block_styles(self):
        for style in (">", ">-", ">+", ">2", ">2-", ">-2", "|+", "|2", "|2-", "|-2"):
            with self.subTest(style=style):
                content = f"  run: {style} # comment\n    echo ${{{{ github.event.pull_request.title }}}}\n"
                scripts = shell_scripts(content, "example.yml")
                self.assertIn("${{ github.event.pull_request.title }}", next(scripts))
                with self.assertRaisesRegex(AssertionError, "Unsupported run block scalar"):
                    next(scripts)


class WorkflowSecurityTest(unittest.TestCase):
    def test_external_actions_are_pinned(self):
        for path in yaml_files(ROOT / ".github", recursive=True):
            content = path.read_text()
            check_yaml_constructs(content, path)
            for line in content.splitlines():
                match = re.match(r"\s*(?:-\s+)?uses\s*:\s*(.*)", line)
                if not match:
                    continue
                ref = match.group(1).strip()
                if ref.startswith(("*", "!", "&")):
                    raise AssertionError(f"Unsupported uses alias, tag or anchor in {path}: {ref}")
                if ref.startswith("./"):
                    continue
                self.assertRegex(ref, r"^[^@\s]+@[0-9a-f]{40} # v[0-9]", str(path))

    def test_main_and_pr_run_full_gradle_build_without_credentials(self):
        for name in ("github-main.yaml", "github-pr.yaml"):
            content = workflow(name)
            self.assertIn("runs-on: ubuntu-latest", content, name)
            self.assertIn("persist-credentials: false", content, name)
            self.assertNotIn("secrets.", content, name)
            self.assertIn("arguments: build", content, name)
            self.assertNotIn("rp.unitOnly", content, name)

    def test_workflows_use_read_only_permissions(self):
        for path in yaml_files(WORKFLOWS):
            content = path.read_text()
            self.assertRegex(content, r"(?m)^permissions:\n  contents: read$")
            self.assertNotIn("id-token: write", content, str(path))
            self.assertNotIn("contents: write", content, str(path))
            self.assertNotRegex(content, r"(?m)^\s*(?:-\s+)?['\"]?[\w-]+['\"]?\s*:\s*"
                                r"(?:write(?:-all)?|['\"]write(?:-all)?['\"])(?:\s|#|$)", str(path))
            self.assertNotRegex(content, r"(?m)^\s*permissions\s*:\s*[{\[*!&]", str(path))
            # Quoted YAML escapes can hide a write grant from textual checks.
            self.assertNotRegex(content, r'(?m)^[ \t]*(?:-\s+)?[\w-]+[ \t]*:\s*"[^"]*\\', str(path))

    def test_release_job_requires_main_and_environment(self):
        content = workflow("github-publish.yaml")
        self.assertIn("if: github.ref == 'refs/heads/main'", content)
        self.assertIn("environment: release", content)
        self.assertIn("workflow_dispatch:", content)

    def test_publish_dispatch_values_do_not_expand_in_shell(self):
        content = workflow("github-publish.yaml")
        for name in ("Create Next Version Commit", "Increment Version"):
            body = step(content, name)
            script = first_shell_script(body)
            self.assertNotIn("${{", script)
            self.assertIn('"-Prelease.incrementer=$INCREMENT"', script)
            self.assertIn('\":$MODULE:markNextVersion\"', script)
            self.assertIn("MODULE: ${{ inputs.module }}", body)
            self.assertIn("INCREMENT: ${{ inputs.increment }}", body)
        for path in yaml_files(ROOT / ".github", recursive=True):
            for script in shell_scripts(path.read_text(), path):
                self.assertNotIn("${{", script, str(path))

    def test_gradle_distribution_has_sha256_checksum(self):
        properties = (ROOT / "gradle" / "wrapper" / "gradle-wrapper.properties").read_text()
        checksums = re.findall(r"^distributionSha256Sum=([0-9a-f]{64})$", properties, re.MULTILINE)
        self.assertEqual(1, len(checksums), "Expected one Gradle distribution SHA-256")

    def test_gradle_wrapper_validation_precedes_gradle(self):
        for name in ("github-pr.yaml", "github-main.yaml", "github-publish.yaml"):
            content = workflow(name)
            validation = content.find("gradle/actions/wrapper-validation@")
            self.assertGreaterEqual(validation, 0, name)
            calls = list(re.finditer(r"gradle/gradle-build-action@|\./gradlew|"
                                     r"\./\.github/actions/for-module-in-group", content))
            self.assertTrue(calls, name)
            for match in calls:
                self.assertLess(validation, match.start(), name)
        self.assertIn("./.github/actions/gradle-build-and-publish", action("for-module-in-group"))

    def test_push_token_is_scoped_to_push_steps(self):
        for path in yaml_files(WORKFLOWS):
            content = path.read_text()
            checkouts = [item for item in re.split(r"(?m)^      - name:", content)
                         if "uses: actions/checkout@" in item]
            self.assertTrue(checkouts, str(path))
            for checkout in checkouts:
                self.assertIn("persist-credentials: false", checkout, str(path))
                self.assertNotIn("TOOLS_GHA_TOKEN", checkout, str(path))
        content = workflow("github-publish.yaml")
        commit = content.index('- name: "Create Next Version Commit"')
        enable = content.index('- name: "Enable push access"')
        push = content.index('- name: "Push Next Version Commit"')
        disable = content.index('- name: "Disable push access"')
        increment = content.index('- name: "Increment Version"')
        self.assertLess(commit, enable)  # the dry-run Gradle commit runs without the token
        self.assertLess(enable, push)
        self.assertLess(push, increment)
        self.assertLess(increment, disable)
        self.assertIn("mode: enable", step(content, "Enable push access"))
        self.assertIn("if: always()", step(content, "Disable push access"))
        self.assertIn("mode: disable", step(content, "Disable push access"))
        composite = action("gradle-build-and-publish")
        build = composite.index('- name: "Gradle: Build & Test"')
        enable = composite.index('- name: "Enable push access for release"')
        release = composite.index('- name: "Gradle: Release Version"')
        disable = composite.index('- name: "Disable push access"')
        publish = composite.index('- name: "Gradle: Publish Artifacts"')
        self.assertLess(build, enable)
        self.assertLess(enable, release)
        self.assertLess(release, disable)
        self.assertLess(disable, publish)
        self.assertIn("if: always()", step(composite, "Disable push access"))
        self.assertIn("mode: disable", step(composite, "Disable push access"))
        self.assertNotIn("GIT_PUSH_TOKEN", step(composite, "Gradle: Build & Test"))
        self.assertNotIn("GIT_PUSH_TOKEN", step(composite, "Gradle: Publish Artifacts"))

    def test_git_push_credentials_action_enables_and_disables(self):
        composite = action("git-push-credentials")
        script = textwrap.dedent(re.search(r"run: \|\n((?:        .*\n)+)", composite).group(1))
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

    def test_release_runs_are_serialized(self):
        content = workflow("github-publish.yaml")
        self.assertIn("concurrency:\n      group: release\n      cancel-in-progress: false", content)

    def test_publish_credentials_are_validated_before_release(self):
        composite = action("gradle-build-and-publish")
        validate = step(composite, "Validate inputs")
        for name in ("OSSRH_USER", "OSSRH_PASSWORD", "SIGNING_KEY", "SIGNING_PASSWORD"):
            self.assertIn(f"{name}: ${{{{ inputs.{name} }}}}", validate)
            self.assertIn(f'"${name}"', validate)
        self.assertLess(composite.index('- name: "Validate inputs"'),
                        composite.index('- name: "Enable push access for release"'))

    def test_remote_publishing_requires_signing(self):
        build_logic = (ROOT / "buildSrc" / "src" / "main" / "kotlin"
                       / "responsive.java-common-conventions.gradle.kts").read_text()
        self.assertIn('name = "ossrh"', build_logic)
        self.assertIn("tasks.withType<PublishToMavenRepository>().configureEach", build_logic)
        self.assertIn("Refusing to publish unsigned artifacts", build_logic)
        self.assertIn('System.getenv("SIGNING_KEY").isNullOrBlank()', build_logic)
        self.assertIn('System.getenv("SIGNING_PASSWORD").isNullOrBlank()', build_logic)
        self.assertNotIn('?: return@signing', build_logic)
        publish = step(action("gradle-build-and-publish"), "Gradle: Publish Artifacts")
        self.assertIn("publishMavenJavaPublicationToOssrhRepository", publish)
        self.assertIn("SIGNING_KEY: ${{ inputs.SIGNING_KEY }}", publish)
        self.assertIn("SIGNING_PASSWORD: ${{ inputs.SIGNING_PASSWORD }}", publish)
        workflow_publish = step(workflow("github-publish.yaml"), "Gradle: Build & Test, Release, Publish")
        self.assertIn("SIGNING_KEY: ${{ secrets.SIGNING_KEY }}", workflow_publish)
        self.assertIn("SIGNING_PASSWORD: ${{ secrets.SIGNING_PASSWORD }}", workflow_publish)


if __name__ == "__main__":
    unittest.main()
