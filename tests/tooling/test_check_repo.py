"""Unit tests for the repository text and design-contract checker."""

from __future__ import annotations

from contextlib import redirect_stdout
from copy import deepcopy
import io
import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest import mock

from scripts import check_repo


SCRIPT_PATH = Path(check_repo.__file__).resolve()


def valid_contract() -> dict:
    return {
        "schema_version": 3,
        "status": "object-native-prototype",
        "implementation_complete": False,
        "authority": "s3-head-conditional-put",
        "consistency": {
            "automatic_local_write_fallback": False,
            "unknown_sql_replay": False,
            "ack_requires": [
                "verified-immutable-dependencies",
                "conditional-head-publication",
                "native-publication",
            ],
        },
        "storage": {
            "local_disk_authoritative": False,
            "immutable_create_only": True,
            "physical_gc_implemented": True,
            "gc_enabled_by_default": False,
        },
        "targets": {
            "aws_standard_validated": False,
            "production_slo_validated": False,
            "long_running_gc_cost_validated": False,
        },
        "scope": {"postgresql_in_initial_scope": False},
        "gates": ["N0", "N1", "N2", "N3", "N4"],
        "quality": {"unit_coverage_percent": 100, "integration_profiles_count_as_unit": False},
        "compatibility": {"legacy_runtime": False, "legacy_sdk": False, "dual_backend": False},
        "profile": {
            "initial_head_format": 6,
            "supported_head_formats": [6, 7, 8, 9, 10, 11],
            "object_format": 2,
            "catalogue_format": 1,
            "page_size": 4096,
            "native_max_pages": 4294967294,
            "default_database_bytes": 10737418240,
            "database_quota_optional": True,
            "chunk_pages": 32,
            "tree_fanout": 256,
            "tree_max_level": 3,
            "head_bytes": 262144,
            "object_bytes": 67174400,
            "result_bytes_default": 52428800,
            "result_bytes_format": 67108864,
            "input_bytes": 67108864,
            "changed_bytes_default": 67108864,
            "cache_bytes_default": 67108864,
            "operation_timeout_seconds": 30,
            "recovery_timeout_seconds": 1800,
            "request_window_default": 4096,
            "request_window_result_bytes_default": 268435456,
            "request_window_format": 65536,
            "closed_windows_retained": 2,
        },
    }


def runtime_sources() -> dict[str, str]:
    """Small independent source witnesses; these are not compiled Rust fixtures."""
    return {
        "crates/scap-object/src/lib.rs": "fn initial_head() { let head = Head { format: 6, }; }\n",
        "crates/scap-object/src/format.rs": "check(matches!(self.format, 6..=11))?;\n",
        "crates/scap-object/src/reclamation.rs": (
            "pub fn gc_prepare() {\n"
            "  base.head.storage.retired(generation);\n"
            "  next.storage.sweep = Some(SweepCheckpoint {});\n}\n"
            "pub fn gc_resume() {\n"
            "  garbage.delete(&prefix, &entry.hash, &entry.etag, deadline);\n}\n"
        ),
        "crates/scap-service/src/config.rs": "pub gc: Option<GarbageConfig>,\n",
        "crates/scap-service/src/daemon.rs": (
            "fn gc_backend(configured: Option<PreparedGarbage>) {\n"
            "  match configured { None => { if deployment.is_some() { return Err(()); } Ok(None) } }\n}\n"
        ),
        "crates/scap-service/src/engine.rs": (
            "Action::GcPrepare { } => self.collector(deployment)?.database.gc_prepare(),\n"
            "Action::GcResume { } => self.collector(deployment)?.database.gc_resume(),\n"
        ),
        "crates/scap-object-store/src/gc.rs": (
            "impl Garbage for GcS3 {\n"
            "  store.request(Method::DELETE, &key, None, Some(etag));\n"
            "  request.header(http::header::IF_MATCH, etag);\n}\n"
        ),
    }


class MarkdownTargetTests(unittest.TestCase):
    def test_extracts_inline_titles_and_reference_definitions(self):
        text = (
            '[named](guide.md "A descriptive title")\n'
            "![image](assets/image.png)\n"
            "[reference]: <another.md>\n"
            "[named-ref][reference]\n"
        )
        self.assertEqual(
            check_repo.markdown_targets(text),
            ["guide.md", "assets/image.png", "<another.md>"],
        )

    def test_ignores_fenced_links_and_accepts_links_after_the_fence(self):
        text = (
            "  ```markdown\n[hidden](missing.md)\n[hidden-ref]: missing.md\n"
            "  ```\n[visible](present.md)\n"
        )
        self.assertEqual(check_repo.markdown_targets(text), ["present.md"])
        self.assertEqual(check_repo.markdown_targets(""), [])

    def test_unclosed_fence_does_not_expose_its_contents(self):
        self.assertEqual(check_repo.markdown_targets("```\n[x](hidden.md)\n"), [])


class TextValidationTests(unittest.TestCase):
    def test_accepts_empty_and_utf8_text(self):
        for raw in (b"", b"valid\n", "有效文本\n".encode()):
            with self.subTest(raw=raw):
                text, errors = check_repo.validate_text(Path("note.md"), raw)
                self.assertEqual(text, raw.decode())
                self.assertEqual(errors, [])

    def test_reports_invalid_utf8_without_attempting_other_parsers(self):
        text, errors = check_repo.validate_text(Path("bad.json"), b"\xff\r ")
        self.assertIsNone(text)
        self.assertEqual(errors, ["not UTF-8: bad.json"])

    def test_reports_newline_line_ending_and_whitespace_independently(self):
        text, errors = check_repo.validate_text(Path("bad.rs"), b"first \r\nsecond\t")
        self.assertEqual(text, "first \r\nsecond\t")
        self.assertEqual(
            errors,
            [
                "missing final newline: bad.rs",
                "non-LF line endings: bad.rs",
                "trailing whitespace: bad.rs:1",
                "trailing whitespace: bad.rs:2",
            ],
        )

    def test_validates_json_but_does_not_parse_other_text_as_json(self):
        text, errors = check_repo.validate_text(Path("data.json"), b'{"value": 1}\n')
        self.assertEqual(text, '{"value": 1}\n')
        self.assertEqual(errors, [])
        _, errors = check_repo.validate_text(Path("data.json"), b"{broken}\n")
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("invalid JSON: data.json:"))
        self.assertEqual(check_repo.validate_text(Path("code.rs"), b"{broken}\n")[1], [])


class ContractTests(unittest.TestCase):
    def test_accepts_current_object_native_prototype_contract(self):
        self.assertEqual(check_repo.check_contract(json.dumps(valid_contract())), [])

    def test_each_contract_invariant_is_enforced(self):
        cases = (
            (("schema_version",), 1, "object-native contract version"),
            (("schema_version",), 2, "object-native contract version"),
            (("schema_version",), 3.0, "object-native contract version"),
            (("status",), "production", "object-native prototype status"),
            (("status",), "design-only", "object-native prototype status"),
            (("status",), "g0-prototype", "object-native prototype status"),
            (("implementation_complete",), True, "implementation remains incomplete"),
            (("implementation_complete",), 0, "implementation remains incomplete"),
            (("authority",), "raft", "S3 HEAD conditional authority"),
            (
                ("consistency", "automatic_local_write_fallback"),
                True,
                "no local-write fallback",
            ),
            (
                ("consistency", "unknown_sql_replay"),
                True,
                "no SQL replay after unknown",
            ),
            (
                ("consistency", "ack_requires"),
                ["conditional-head-publication", "native-publication"],
                "ACK requires durable objects, conditional HEAD, and native publication",
            ),
            (
                ("consistency", "ack_requires"),
                ["native-publication", "conditional-head-publication", "verified-immutable-dependencies"],
                "ACK requires durable objects, conditional HEAD, and native publication",
            ),
            (("storage", "local_disk_authoritative"), True, "local disk is not authoritative"),
            (("storage", "immutable_create_only"), False, "immutable objects are create-only"),
            (("storage", "immutable_create_only"), 1, "immutable objects are create-only"),
            (("storage", "physical_gc_implemented"), False, "physical GC is implemented"),
            (("storage", "gc_enabled_by_default"), True, "physical GC remains opt in"),
            (("targets", "aws_standard_validated"), True, "AWS Standard remains unvalidated"),
            (("targets", "production_slo_validated"), True, "production SLO remains unvalidated"),
            (("targets", "long_running_gc_cost_validated"), True, "long-running GC cost remains unvalidated"),
            (("scope", "postgresql_in_initial_scope"), True, "no PostgreSQL initial scope"),
            (("gates",), ["N0", "N1", "N2", "N3"], "complete gate sequence"),
            (("gates",), ["N0", "N1", "N2", "N3", "N4", "N4"], "complete gate sequence"),
            (("gates",), ["N1", "N0", "N2", "N3", "N4"], "complete gate sequence"),
            (("quality", "unit_coverage_percent"), 99, "100 percent unit coverage"),
            (("quality", "unit_coverage_percent"), 100.0, "100 percent unit coverage"),
            (
                ("quality", "integration_profiles_count_as_unit"),
                True,
                "integration profiles cannot count as unit",
            ),
            (("compatibility", "legacy_runtime"), True, "no legacy runtime"),
            (("compatibility", "legacy_sdk"), True, "no legacy SDK"),
            (("compatibility", "dual_backend"), True, "no dual backend"),
            (("profile", "native_max_pages"), 65, "configurable production capacity profile"),
            (("profile", "initial_head_format"), 5, "configurable production capacity profile"),
            (("profile", "initial_head_format"), 9, "configurable production capacity profile"),
            (("profile", "supported_head_formats"), [5], "configurable production capacity profile"),
            (("profile", "supported_head_formats"), [6, 7, 8], "configurable production capacity profile"),
            (("profile", "object_format"), 3, "configurable production capacity profile"),
            (("profile", "catalogue_format"), 2, "configurable production capacity profile"),
            (("profile", "page_size"), 8192, "configurable production capacity profile"),
            (("profile", "unknown_capacity"), 1, "configurable production capacity profile"),
        )
        for keys, value, invariant in cases:
            with self.subTest(keys=keys, value=value):
                contract = deepcopy(valid_contract())
                destination = contract
                for key in keys[:-1]:
                    destination = destination[key]
                destination[keys[-1]] = value
                self.assertEqual(
                    check_repo.check_contract(json.dumps(contract)),
                    [f"design contract mismatch: {invariant}"],
                )

    def test_malformed_json_and_missing_or_incompatible_structure_fail(self):
        for text in ("{", "{}", "[]", "null", '{"status": []}'):
            with self.subTest(text=text):
                errors = check_repo.check_contract(text)
                self.assertEqual(len(errors), 1)
                self.assertTrue(errors[0].startswith("invalid design contract structure:"))


class RepositoryFixture(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        for relative in check_repo.REQUIRED:
            self.write(relative, "fixture\n")
        for relative, source in runtime_sources().items():
            self.write(relative, source)
        self.write("contracts/design-contract.json", json.dumps(valid_contract()) + "\n")

    def write(self, relative: str, content: str | bytes) -> Path:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content.encode() if isinstance(content, str) else content)
        return path

    def run_main(self) -> tuple[int, str]:
        output = io.StringIO()
        with redirect_stdout(output):
            status = check_repo.main(self.root)
        return status, output.getvalue()


class RepositoryTests(RepositoryFixture):
    def test_complete_repository_passes_and_reports_counts(self):
        result = check_repo.check_repository(self.root)
        self.assertEqual(result.failures, ())
        self.assertEqual(result.checked, len(check_repo.REQUIRED))
        self.assertEqual(result.local_links, 0)
        status, output = self.run_main()
        self.assertEqual(status, 0)
        self.assertIn(f"OK: {len(check_repo.REQUIRED)} text files, 0 local links", output)
        self.assertIn("no database or fault-injection tests were run", output)

    def test_new_engineering_documents_are_required(self):
        for relative in (
            "docs/engineering/object-runtime.md",
            "docs/engineering/testability-and-coverage.md",
        ):
            with self.subTest(relative=relative):
                self.assertIn(relative, check_repo.REQUIRED)
                (self.root / relative).unlink()
        status, output = self.run_main()
        self.assertEqual(status, 1)
        self.assertIn("Repository checks failed:", output)
        self.assertIn("- missing required file: docs/engineering/object-runtime.md", output)
        self.assertIn("- missing required file: docs/engineering/testability-and-coverage.md", output)
        self.assertNotIn("OK:", output)

    def test_missing_manifest_fails_without_trying_to_parse_it(self):
        (self.root / "contracts/design-contract.json").unlink()
        self.assertEqual(
            check_repo.check_repository(self.root).failures,
            ("missing required file: contracts/design-contract.json",),
        )

    def test_missing_repository_reports_required_files(self):
        result = check_repo.check_repository(self.root / "does-not-exist")
        self.assertEqual(result.checked, 0)
        self.assertEqual(len(result.failures), len(check_repo.REQUIRED))

    def test_rust_toml_and_named_text_files_are_checked(self):
        self.write("crates/example/src/lib.rs", b"fn example() {} ")
        self.write("Cargo.toml", b'[workspace]\r\n')
        self.write(".gitignore", b"target ")
        result = check_repo.check_repository(self.root)
        self.assertEqual(result.checked, len(check_repo.REQUIRED) + 3)
        self.assertIn("missing final newline: crates/example/src/lib.rs", result.failures)
        self.assertIn("trailing whitespace: crates/example/src/lib.rs:1", result.failures)
        self.assertIn("non-LF line endings: Cargo.toml", result.failures)
        self.assertIn("missing final newline: .gitignore", result.failures)

    def test_excludes_outputs_dependencies_and_unrecognized_files(self):
        for directory in (".git", "node_modules", "target", "__pycache__", ".venv", "coverage", "vendor"):
            self.write(f"nested/{directory}/bad.md", b"\xff")
        self.write(".coverage", b"\xff")
        self.write(".coverage.machine.123.json", b"\xff")
        self.write("unknown.bin", b"\xff")
        (self.root / "dangling.md").symlink_to(self.root / "missing-target")
        result = check_repo.check_repository(self.root)
        self.assertEqual(result.failures, ())
        self.assertEqual(result.checked, len(check_repo.REQUIRED))

    def test_invalid_utf8_is_a_reported_failure(self):
        self.write("invalid.md", b"\xff")
        result = check_repo.check_repository(self.root)
        self.assertEqual(result.failures, ("not UTF-8: invalid.md",))

    def test_unreadable_text_file_is_reported(self):
        bad_path = self.write("unreadable.md", "valid\n")
        original = Path.read_bytes

        def read_bytes(path):
            if path == bad_path:
                raise OSError("simulated read failure")
            return original(path)

        with mock.patch.object(Path, "read_bytes", read_bytes):
            result = check_repo.check_repository(self.root)
        self.assertIn("cannot read file: unreadable.md: simulated read failure", result.failures)

    def test_manifest_read_errors_are_reported_without_crashing(self):
        manifest_path = self.root / "contracts/design-contract.json"
        original = Path.read_text

        def read_text(path, *args, **kwargs):
            if path == manifest_path:
                raise OSError("manifest is unreadable")
            return original(path, *args, **kwargs)

        with mock.patch.object(Path, "read_text", read_text):
            result = check_repo.check_repository(self.root)
        self.assertIn("cannot read design contract: manifest is unreadable", result.failures)

    def test_invalid_utf8_manifest_does_not_crash_contract_check(self):
        self.write("contracts/design-contract.json", b"\xff")
        result = check_repo.check_repository(self.root)
        self.assertIn("not UTF-8: contracts/design-contract.json", result.failures)
        self.assertTrue(any(item.startswith("cannot read design contract:") for item in result.failures))

    def test_malformed_manifest_reports_json_and_contract_errors(self):
        self.write("contracts/design-contract.json", "{broken}\n")
        result = check_repo.check_repository(self.root)
        self.assertTrue(any(item.startswith("invalid JSON: contracts/design-contract.json:") for item in result.failures))
        self.assertTrue(any(item.startswith("invalid design contract structure:") for item in result.failures))


class RuntimeContractTests(RepositoryFixture):
    def test_current_source_witnesses_support_the_declared_capabilities(self):
        self.assertEqual(check_repo.check_runtime_contract(self.root, valid_contract()), [])

    def test_source_changes_cannot_keep_an_old_green_claim(self):
        cases = (
            ("crates/scap-object/src/lib.rs", "format: 6", "format: 5", "initial HEAD producer matches the declared format"),
            ("crates/scap-object/src/lib.rs", "fn initial_head", "fn old_initial_head", "initial HEAD producer matches the declared format"),
            ("crates/scap-object/src/format.rs", "6..=11", "6..=8", "HEAD decoder matches the declared supported formats"),
            ("crates/scap-object/src/format.rs", "matches!", "other!", "HEAD decoder matches the declared supported formats"),
            ("crates/scap-object/src/reclamation.rs", "pub fn gc_prepare", "fn old_prepare", "physical GC core retains checkpoint and original ETag deletion"),
            ("crates/scap-object/src/reclamation.rs", "&entry.etag", "&refreshed_etag", "physical GC core retains checkpoint and original ETag deletion"),
            ("crates/scap-service/src/engine.rs", "database.gc_resume", "database.unwired", "physical GC is connected to service actions"),
            ("crates/scap-service/src/config.rs", "Option<GarbageConfig>", "GarbageConfig", "GC credentials remain optional with no implicit backend"),
            ("crates/scap-service/src/daemon.rs", "fn gc_backend", "fn old_backend", "GC credentials remain optional with no implicit backend"),
            ("crates/scap-service/src/daemon.rs", "configured: Option<PreparedGarbage>", "configured: PreparedGarbage", "GC credentials remain optional with no implicit backend"),
            ("crates/scap-service/src/daemon.rs", "Ok(None)", "Ok(Some(default_gc))", "GC credentials remain optional with no implicit backend"),
            ("crates/scap-object-store/src/gc.rs", "Some(etag)", "None", "physical deletion retains an If-Match transport"),
        )
        baseline = runtime_sources()
        for path, old, new, rule in cases:
            with self.subTest(path=path, old=old):
                self.write(path, baseline[path].replace(old, new))
                self.assertEqual(check_repo.check_runtime_contract(self.root, valid_contract()),
                                 [f"runtime contract mismatch: {rule}"])
                self.assertIn(f"runtime contract mismatch: {rule}",
                              check_repo.check_repository(self.root).failures)
                self.write(path, baseline[path])

    def test_commented_out_implementation_does_not_count_as_a_witness(self):
        path = "crates/scap-object/src/reclamation.rs"
        source = runtime_sources()[path]
        for commented in ("/*\n" + source + "*/\n", "\n".join("// " + line for line in source.splitlines()) + "\n"):
            self.write(path, commented)
            self.assertEqual(check_repo.check_runtime_contract(self.root, valid_contract()),
                             ["runtime contract mismatch: physical GC core retains checkpoint and original ETag deletion"])

    def test_unreadable_or_invalid_source_fails_closed(self):
        path = self.root / "crates/scap-object/src/format.rs"
        path.unlink()
        failures = check_repo.check_runtime_contract(self.root, valid_contract())
        self.assertEqual(len(failures), 1)
        self.assertIn("cannot read runtime contract source: crates/scap-object/src/format.rs:", failures[0])
        path.write_bytes(b"\xff")
        failures = check_repo.check_runtime_contract(self.root, valid_contract())
        self.assertEqual(len(failures), 1)
        self.assertIn("cannot read runtime contract source: crates/scap-object/src/format.rs:", failures[0])


class MarkdownValidationTests(RepositoryFixture):
    def test_accepts_external_anchor_and_valid_local_targets(self):
        self.write("docs/page one.md", "# Target\n")
        self.write("docs/source.md", (
            "[https](https://example.test/path)\n"
            "[network](//example.test/path)\n"
            "[anchor](#heading)\n"
            "[query](?view=1)\n"
            "[local](page%20one.md#heading)\n"
            "[reference]: <page%20one.md>\n"
        ))
        result = check_repo.check_repository(self.root)
        self.assertEqual(result.failures, ())
        self.assertEqual(result.local_links, 2)

    def test_reports_missing_and_escaping_links(self):
        path = self.write("docs/source.md", "[missing](missing.md)\n[escape](../../outside.md)\n")
        errors, count = check_repo.check_markdown(path.read_text(), path, self.root)
        self.assertEqual(count, 2)
        self.assertEqual(errors, [
            "broken local link: docs/source.md: missing.md",
            "local link escapes repository: docs/source.md: ../../outside.md",
        ])

    def test_symlink_does_not_allow_a_link_to_escape_the_repository(self):
        with tempfile.TemporaryDirectory() as outside:
            destination = Path(outside) / "outside.md"
            destination.write_text("outside\n")
            (self.root / "shortcut.md").symlink_to(destination)
            path = self.root / "README.md"
            errors, count = check_repo.check_markdown("[shortcut](shortcut.md)\n", path, self.root)
        self.assertEqual(count, 1)
        self.assertEqual(errors, ["local link escapes repository: README.md: shortcut.md"])

    def test_reports_chat_only_markers(self):
        path = self.root / "README.md"
        for marker in ("genui", "sandbox:", "/workspace/scratch/"):
            with self.subTest(marker=marker):
                errors, count = check_repo.check_markdown(marker + "\n", path, self.root)
                self.assertEqual(errors, ["chat-only reference in repository Markdown: README.md"])
                self.assertEqual(count, 0)

    def test_checks_unbalanced_fences_without_parsing_hidden_links(self):
        path = self.root / "README.md"
        errors, count = check_repo.check_markdown("```\n[x](missing.md)\n", path, self.root)
        self.assertEqual(errors, ["unbalanced code fence: README.md"])
        self.assertEqual(count, 0)
        self.assertEqual(check_repo.check_markdown("```\n[x](missing.md)\n```\n", path, self.root), ([], 0))

    def test_malformed_url_is_reported_and_does_not_abort_other_links(self):
        path = self.root / "README.md"
        errors, count = check_repo.check_markdown("[bad](https://[invalid)\n[ok](AGENTS.md)\n", path, self.root)
        self.assertEqual(count, 1)
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("invalid Markdown link: README.md: https://[invalid:"))


class EntrypointTests(RepositoryFixture):
    def test_real_main_guard_exits_with_the_check_result(self):
        original_resolve = Path.resolve
        synthetic_script = self.root / "scripts/check_repo.py"

        def resolve(path, *args, **kwargs):
            if path == SCRIPT_PATH:
                return synthetic_script
            return original_resolve(path, *args, **kwargs)

        for expected_status in (0, 1):
            with self.subTest(expected_status=expected_status):
                if expected_status:
                    (self.root / "README.md").unlink()
                output = io.StringIO()
                with mock.patch.object(Path, "resolve", resolve), redirect_stdout(output):
                    with self.assertRaises(SystemExit) as raised:
                        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")
                self.assertEqual(raised.exception.code, expected_status)
                self.assertIn("OK:" if expected_status == 0 else "Repository checks failed:", output.getvalue())
