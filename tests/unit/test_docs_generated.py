"""The generated tables of the technical documentation match the code, the configuration and the evidence."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark", reason="the schemas are pyspark types (cfpb-platform-spark image)")

from config.settings import SOURCE_CSV_HEADER, load_quality_thresholds, load_taxonomy_mapping  # noqa: E402
from processing.aggregates import response_measure_name  # noqa: E402
from processing.reference import load_curation_rules  # noqa: E402
from processing.schemas import CSV_TO_SOURCE_FIELD, CURATED_SCHEMA  # noqa: E402
from scripts import build_docs  # noqa: E402

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = REPO_ROOT / "docs"


def _read(name: str) -> str:
    return (DOCS_DIR / name).read_text(encoding="utf-8")


def test_every_curated_field_is_described_and_nothing_else() -> None:
    assert set(build_docs.CURATED_FIELD_NOTES) == set(CURATED_SCHEMA.fieldNames())


def test_every_source_field_is_described_and_nothing_else() -> None:
    assert set(build_docs.SOURCE_FIELD_NOTES) == {CSV_TO_SOURCE_FIELD[name] for name in SOURCE_CSV_HEADER}


def test_every_spark_type_of_the_curated_schema_has_a_bson_type() -> None:
    used = {field.dataType.simpleString() for field in CURATED_SCHEMA.fields}
    assert used <= set(build_docs.SPARK_TO_BSON)


def test_documents_are_up_to_date() -> None:
    stale = [
        path.relative_to(REPO_ROOT).as_posix()
        for path, (current, rendered) in build_docs.rendered_documents().items()
        if current != rendered
    ]
    assert not stale, f"regenerate with `python -m scripts.build_docs`: {stale}"


def test_every_block_has_exactly_one_marker_pair() -> None:
    for name, (document, _builder) in build_docs.BLOCKS.items():
        text = _read(document)
        assert text.count(build_docs.BEGIN_MARKER.format(name=name)) == 1, name
        assert text.count(build_docs.END_MARKER.format(name=name)) == 1, name


def test_data_dictionary_lists_every_curated_field_with_its_nullability() -> None:
    text = _read("data-dictionary.md")
    for field in CURATED_SCHEMA.fields:
        row = re.search(rf"^\| \d+ \| `{field.name}`.*$", text, flags=re.MULTILINE)
        assert row, f"docs/data-dictionary.md has no row for {field.name}"
        assert f"| {'yes' if field.nullable else 'no'} |" in row.group(0), field.name


def test_data_dictionary_names_the_real_aggregate_measures() -> None:
    text = _read("data-dictionary.md")
    for value in load_curation_rules().company_response_std_values:
        assert f"`{response_measure_name(value)}`" in text, value
    for spec in build_docs.aggregate_specs():
        assert f"### `{spec.name}`" in text
        assert spec.measures[0][0] == "complaints", spec.name


def test_quality_page_lists_every_check_of_the_thresholds_file() -> None:
    text = _read("data-quality.md")
    thresholds = load_quality_thresholds()
    for severity in ("fail", "warn"):
        for check in thresholds[severity]:
            row = re.search(rf"^\| `{check['name']}` \|.*$", text, flags=re.MULTILINE)
            assert row, f"docs/data-quality.md has no row for the check {check['name']}"
            assert f"**{severity}**" in row.group(0), check["name"]


def test_taxonomy_page_lists_every_mapped_source_label() -> None:
    text = _read("taxonomy-mapping.md")
    mapping = load_taxonomy_mapping()
    rules = load_curation_rules()
    for entry in mapping["sub_product_mapping"]:
        assert f"`{entry['sub_product_src']}`" in text, entry["sub_product_src"]
        assert f"`{entry['sub_product_std']}`" in text, entry["sub_product_std"]
    for _product, issue, _group in rules.issue_level_groups:
        assert f"`{issue}`" in text, issue
    for _product, _issue, sub_issue, _group in rules.sub_issue_level_groups:
        if sub_issue is not None:
            assert f"`{sub_issue}`" in text, sub_issue
    for group in (*rules.issue_groups, rules.unmapped_issue_group_std):
        assert f"`{group}`" in text, group
    assert "team's analytical judgement" in text


def test_profile_combinations_sum_to_the_scope_and_follow_the_mapping() -> None:
    combinations = build_docs.classified_combinations()
    profile = build_docs._profile()["in_scope"]
    assert sum(item.rows for item in combinations) == profile["total_rows"]
    rules = load_curation_rules()
    allowed_groups = {*rules.issue_groups, rules.unmapped_issue_group_std}
    assert {item.issue_group_std for item in combinations} <= allowed_groups
    for item in combinations:
        assert item.issue_unmapped == (item.issue_group_std == rules.unmapped_issue_group_std)
        if item.ambiguous_legacy:
            assert item.taxonomy_era != "current"


def test_classify_combination_mirrors_the_documented_rules() -> None:
    rules = load_curation_rules()

    def classify(product: str, sub_product: str, issue: str, sub_issue: str) -> build_docs.Combination:
        raw = {
            "product": product,
            "sub_product": sub_product,
            "issue": issue,
            "sub_issue": sub_issue,
            "rows": 1,
        }
        return build_docs.classify_combination(rules, raw)

    legacy = classify(
        "Bank account or service", "Cashing a check without an account", "Deposits and withdrawals", ""
    )
    assert legacy.sub_product_std == "Check cashing without an account (legacy)"
    assert legacy.ambiguous_legacy and not legacy.taxonomy_anomaly
    assert legacy.issue_group_std == "Deposits and withdrawals"
    assert legacy.sub_issue is None

    split = classify(
        "Checking or savings account", "Checking account", "Managing an account", "Cashing a check"
    )
    assert split.issue_group_std == "Deposits and withdrawals"

    anomaly = classify("Checking or savings account", "", "Improper use of your report", "N/A")
    assert anomaly.taxonomy_anomaly and anomaly.sub_product is None and anomaly.sub_issue is None
    assert anomaly.sub_product_std == rules.unknown_sub_product_std
    assert not anomaly.sub_product_unmapped

    unknown = classify("Checking or savings account", "Money market account", "", "")
    assert unknown.sub_product_unmapped and unknown.issue_unmapped
    assert unknown.issue_group_std == rules.unmapped_issue_group_std


def test_render_document_replaces_only_the_named_block() -> None:
    begin = build_docs.BEGIN_MARKER.format(name="demo")
    end = build_docs.END_MARKER.format(name="demo")
    text = f"before\n{begin}\nold\n{end}\nafter\n"
    rendered = build_docs.render_document(text, {"demo": "new \\1 line"})
    assert rendered == f"before\n{begin}\nnew \\1 line\n{end}\nafter\n"
    assert build_docs.render_document(rendered, {"demo": "new \\1 line"}) == rendered
    with pytest.raises(ValueError, match="no generated block"):
        build_docs.render_document(text, {"missing": "x"})


def test_check_mode_reports_a_stale_document(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for document in {document for document, _builder in build_docs.BLOCKS.values()}:
        (tmp_path / document).write_text(_read(document), encoding="utf-8", newline="\n")
    assert all(current == rendered for current, rendered in build_docs.rendered_documents(tmp_path).values())
    target = tmp_path / "data-quality.md"
    target.write_text(
        target.read_text(encoding="utf-8").replace("| `rejected_share` |", "| `edited` |"), encoding="utf-8"
    )
    stale = [
        path.name
        for path, (current, rendered) in build_docs.rendered_documents(tmp_path).items()
        if current != rendered
    ]
    assert stale == ["data-quality.md"]


def test_pre_commit_pins_the_same_ruff_as_the_requirements() -> None:
    pinned = re.search(
        r"^ruff==(\S+)$", (REPO_ROOT / "requirements" / "dev.txt").read_text(encoding="utf-8"), re.MULTILINE
    )
    assert pinned
    config = (REPO_ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
    assert f"rev: v{pinned.group(1)}" in config
