"""Curation rules as pure DataFrame-to-DataFrame functions.

Each function adds or replaces a few columns and nothing else, so it can be
tested on a handful of rows. :func:`apply_curation_rules` chains them in the
only valid order; the jobs call that, then :func:`deduplicate` and
:func:`select_curated`.

Column conventions while a row travels through the rules:

* the 15 source fields keep their common names (``processing.schemas.SOURCE_FIELDS``)
  and hold *normalised* text (trimmed; empty, ``None`` and ``N/A`` become null;
  API timestamps reduced to their UTC date) after :func:`normalise_source_fields`;
* ``<field>_raw`` columns keep the untouched source text where the curated
  schema or the quality report needs it;
* helper flags (``*_invalid``, ``*_unmapped``, ``sub_issue_not_applicable``)
  feed the quality report and are dropped by :func:`select_curated`.

The session runs with ANSI SQL enabled (the Spark 4 default), so every
conversion that can fail uses a ``try_`` function or a guarded ``when``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, date, datetime
from itertools import chain

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from processing.reference import CurationRules
from processing.schemas import (
    CSV_TO_SOURCE_FIELD,
    CURATED_COLUMNS,
    LINEAGE_FIELDS,
    SOURCE_FIELDS,
    SOURCE_SYSTEM_API,
)

API_OBJECT_PATTERN = r"(raw/cfpb/api/.*)$"
API_TIMESTAMP_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"
ISO_DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"
DIGITS_PATTERN = r"^[0-9]+$"

RAW_FIELDS: tuple[str, ...] = (
    "complaint_id",
    "date_received",
    "date_sent_to_company",
    "state",
    "timely",
    "company_response",
)
"""Source fields whose untouched text is kept in a ``<field>_raw`` column."""

REJECT_MISSING_COMPLAINT_ID = "missing_complaint_id"
REJECT_NON_NUMERIC_COMPLAINT_ID = "non_numeric_complaint_id"
REJECT_MISSING_DATE_RECEIVED = "missing_date_received"
REJECT_UNPARSEABLE_DATE_RECEIVED = "unparseable_date_received"
REJECT_DATE_RECEIVED_IN_FUTURE = "date_received_in_future"
REJECT_DATE_RECEIVED_TOO_EARLY = "date_received_before_cfpb_opened"

REJECT_REASONS: tuple[str, ...] = (
    REJECT_MISSING_COMPLAINT_ID,
    REJECT_NON_NUMERIC_COMPLAINT_ID,
    REJECT_MISSING_DATE_RECEIVED,
    REJECT_UNPARSEABLE_DATE_RECEIVED,
    REJECT_DATE_RECEIVED_IN_FUTURE,
    REJECT_DATE_RECEIVED_TOO_EARLY,
)

ZIP_FULL, ZIP_MASKED3, ZIP_MASKED_ALL, ZIP_MISSING, ZIP_INVALID = (
    "full",
    "masked3",
    "masked_all",
    "missing",
    "invalid",
)
INTERVAL_OK, INTERVAL_NEGATIVE, INTERVAL_MISSING_DATE = "ok", "negative", "missing_date"
STATE_MISSING, STATE_INVALID = "missing", "invalid"
DEDUP_KEPT, DEDUP_EXACT, DEDUP_CONFLICTING = "kept", "exact_duplicate", "conflicting_duplicate"
DEDUP_REJECTED = "rejected"

_HASH_FIELD_SEPARATOR = "\x1f"
_HASH_NULL_MARKER = "\x00"

HASHED_VALUE_SUFFIX = "_hashed"
RETYPED_SOURCE_FIELDS: tuple[str, ...] = ("date_received", "date_sent_to_company", "state", "submitted_via")
"""Source fields that a later rule retypes or overwrites (``complaint_id`` is the join key, not compared).

Their normalised text, the value that entered ``record_hash``, is kept in a
``<field>_hashed`` helper column so that two versions of a complaint are
compared on what was hashed, not on the validated value.
"""


def reject_reason_description(reason: str, rules: CurationRules) -> str:
    """Return the human-readable form of a rejection reason code."""
    descriptions = {
        REJECT_MISSING_COMPLAINT_ID: "missing complaint_id",
        REJECT_NON_NUMERIC_COMPLAINT_ID: "non-numeric complaint_id",
        REJECT_MISSING_DATE_RECEIVED: "missing date_received",
        REJECT_UNPARSEABLE_DATE_RECEIVED: "unparseable date_received",
        REJECT_DATE_RECEIVED_IN_FUTURE: "date_received in the future",
        REJECT_DATE_RECEIVED_TOO_EARLY: (
            f"date_received before {rules.earliest_valid_date_received.isoformat()}"
        ),
    }
    return descriptions[reason]


# --------------------------------------------------------------------------- sources
def csv_to_source_fields(frame: DataFrame) -> DataFrame:
    """Rename the 15 CSV header columns to the common field names (values untouched)."""
    renamed = [F.col(f"`{header}`").alias(field) for header, field in CSV_TO_SOURCE_FIELD.items()]
    others = [F.col(f"`{name}`") for name in frame.columns if name not in CSV_TO_SOURCE_FIELD]
    return frame.select(*renamed, *others)


def with_lineage(
    frame: DataFrame,
    *,
    source_system: str,
    source_object: str | None,
    ingest_run_id: str | None,
    ingested_at: datetime | None,
) -> DataFrame:
    """Attach the same lineage (where a row came from) to every row of ``frame``."""
    instant = None if ingested_at is None else ingested_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    return frame.withColumns(
        {
            "source_system": F.lit(source_system),
            "source_object": F.lit(source_object).cast("string"),
            "ingest_run_id": F.lit(ingest_run_id).cast("string"),
            "ingested_at": F.lit(instant).cast("timestamp"),
        }
    )


def api_source_key_sets(responses: DataFrame) -> DataFrame:
    """Return the distinct, sorted ``_source`` key sets found in stored API responses.

    One row per distinct key set (column ``keys``); the job validates each with
    ``processing.schemas.validate_api_source_keys``.
    """
    return (
        responses.select(F.explode("hits.hits").alias("hit"))
        .select(F.array_sort(F.map_keys("hit._source")).alias("keys"))
        .distinct()
    )


def api_hits_to_source(responses: DataFrame, runs: DataFrame) -> DataFrame:
    """Turn stored API response bodies into rows of the common source schema.

    ``responses`` holds one row per stored page, read with
    ``API_RESPONSE_SCHEMA`` plus an ``object_uri`` column (the file it came
    from). ``runs`` maps ``run_prefix`` to ``ingest_run_id`` and ``ingested_at``.
    Values are copied verbatim; a key absent from a record becomes null.
    """
    hits = responses.select(
        F.regexp_extract("object_uri", API_OBJECT_PATTERN, 1).alias("source_object"),
        F.explode("hits.hits").alias("hit"),
    )
    fields = [F.try_element_at(F.col("hit._source"), F.lit(name)).alias(name) for name in SOURCE_FIELDS]
    rows = hits.select(*fields, "source_object").withColumn(
        "run_prefix", F.regexp_extract("source_object", r"^(.*/)[^/]+$", 1)
    )
    return (
        rows.join(F.broadcast(runs), on="run_prefix", how="left")
        .withColumn("source_system", F.lit(SOURCE_SYSTEM_API))
        .select(*SOURCE_FIELDS, *LINEAGE_FIELDS)
    )


def with_scope_flag(frame: DataFrame, products_in_scope: Sequence[str]) -> DataFrame:
    """Add ``in_scope``: true when ``product`` is exactly one of the labels in scope.

    The match is on the untouched source value, case-sensitive, with no
    trimming and no date logic, exactly like the ``product`` filter of the API.
    """
    return frame.withColumn("in_scope", F.coalesce(F.col("product").isin(*products_in_scope), F.lit(False)))


# ---------------------------------------------------------------------- normalisation
def _trimmed(column: Column) -> Column:
    return F.regexp_replace(column, r"^\s+|\s+$", "")


def _blank_to_null(column: Column) -> Column:
    return F.when(_trimmed(column) == "", F.lit(None)).otherwise(column)


def normalise_source_fields(frame: DataFrame, null_tokens: Sequence[str]) -> DataFrame:
    """Normalise the 15 source fields in place and keep the raw text where needed.

    Every field is trimmed and the tokens in ``null_tokens`` (empty string,
    ``None``, ``N/A``) become null. The two date fields are additionally
    reduced to ``YYYY-MM-DD`` when they hold an API timestamp
    (``2026-10-08T09:17:11.000Z``), so a CSV row and an API hit of the same
    record have identical normalised values. ``<field>_raw`` columns keep the
    untouched text of the fields listed in ``RAW_FIELDS`` (blank becomes null).
    """
    columns = {f"{name}_raw": _blank_to_null(F.col(name)) for name in RAW_FIELDS}
    for name in SOURCE_FIELDS:
        trimmed = _trimmed(F.col(name))
        cleaned = F.when(trimmed.isin(*null_tokens), F.lit(None)).otherwise(trimmed)
        if name in ("date_received", "date_sent_to_company"):
            cleaned = F.when(cleaned.rlike(API_TIMESTAMP_PATTERN), F.substring(cleaned, 1, 10)).otherwise(
                cleaned
            )
        columns[name] = cleaned
    return frame.withColumns(columns)


def with_record_hash(frame: DataFrame) -> DataFrame:
    """Add ``record_hash``: SHA-256 over the 15 normalised source fields, in CSV order.

    Nulls are encoded with a marker that cannot occur in the data, so a null
    and an empty value never collide. Must run after
    :func:`normalise_source_fields` and before any field is retyped.
    """
    parts = [F.coalesce(F.col(name), F.lit(_HASH_NULL_MARKER)) for name in SOURCE_FIELDS]
    return frame.withColumn("record_hash", F.sha2(F.concat_ws(_HASH_FIELD_SEPARATOR, *parts), 256))


def with_hashed_values(frame: DataFrame) -> DataFrame:
    """Keep the hashed text of the fields in ``RETYPED_SOURCE_FIELDS`` as ``<field>_hashed``.

    Must run right after :func:`with_record_hash`, before any field is retyped.
    """
    return frame.withColumns({f"{name}{HASHED_VALUE_SUFFIX}": F.col(name) for name in RETYPED_SOURCE_FIELDS})


# ----------------------------------------------------------------------- typed fields
def with_parsed_complaint_id(frame: DataFrame) -> DataFrame:
    """Replace ``complaint_id`` by a long; flag missing and non-numeric identifiers.

    Adds ``complaint_id_missing`` and ``complaint_id_invalid``. Only plain
    digits that fit a 64-bit integer are accepted.
    """
    text = F.col("complaint_id")
    parsed = F.when(text.rlike(DIGITS_PATTERN), text.try_cast("long"))
    return frame.withColumns(
        {
            "complaint_id_missing": text.isNull(),
            "complaint_id_invalid": text.isNotNull() & parsed.isNull(),
            "complaint_id": parsed,
        }
    )


def _strict_date(text: Column) -> Column:
    """Parse ``YYYY-MM-DD`` strictly; anything else (including 2026-13-45) gives null."""
    return F.when(text.rlike(ISO_DATE_PATTERN), F.try_to_timestamp(text, F.lit("yyyy-MM-dd")).cast("date"))


def with_parsed_dates(frame: DataFrame) -> DataFrame:
    """Replace the two date fields by real dates; flag values that do not parse.

    Adds ``date_received_missing``, ``date_received_invalid`` (text present but
    not a calendar date) and ``date_sent_invalid``.
    """
    received_text, sent_text = F.col("date_received"), F.col("date_sent_to_company")
    received, sent = _strict_date(received_text), _strict_date(sent_text)
    return frame.withColumns(
        {
            "date_received_missing": received_text.isNull(),
            "date_received_invalid": received_text.isNotNull() & received.isNull(),
            "date_sent_invalid": sent_text.isNotNull() & sent.isNull(),
            "date_received": received,
            "date_sent_to_company": sent,
        }
    )


def with_rejection_reasons(frame: DataFrame, *, as_of: date, earliest_valid: date) -> DataFrame:
    """Add ``reject_reasons``: the reason codes that quarantine a row (empty when none).

    A row is rejected when its identifier is missing or not numeric, or when
    ``date_received`` is missing, unparseable, later than ``as_of`` (the UTC
    run date) or earlier than ``earliest_valid`` (the day the CFPB opened).
    """
    received = F.col("date_received")
    candidates = [
        F.when(F.col("complaint_id_missing"), F.lit(REJECT_MISSING_COMPLAINT_ID)),
        F.when(F.col("complaint_id_invalid"), F.lit(REJECT_NON_NUMERIC_COMPLAINT_ID)),
        F.when(F.col("date_received_missing"), F.lit(REJECT_MISSING_DATE_RECEIVED)),
        F.when(F.col("date_received_invalid"), F.lit(REJECT_UNPARSEABLE_DATE_RECEIVED)),
        F.when(received > F.lit(as_of), F.lit(REJECT_DATE_RECEIVED_IN_FUTURE)),
        F.when(received < F.lit(earliest_valid), F.lit(REJECT_DATE_RECEIVED_TOO_EARLY)),
    ]
    return frame.withColumn(
        "reject_reasons", F.filter(F.array(*candidates), lambda reason: reason.isNotNull())
    )


def with_time_parts(frame: DataFrame) -> DataFrame:
    """Add ``year``, ``month`` and ``year_month`` (``YYYY-MM``) from ``date_received``."""
    received = F.col("date_received")
    return frame.withColumns(
        {
            "year": F.year(received),
            "month": F.month(received),
            "year_month": F.date_format(received, "yyyy-MM"),
        }
    )


def with_referral_interval(frame: DataFrame) -> DataFrame:
    """Add ``days_to_referral`` and ``referral_interval_flag``.

    The interval is ``date_sent_to_company - date_received`` in days: the time
    the CFPB took to refer the complaint, not the company's resolution time.
    """
    days = F.datediff(F.col("date_sent_to_company"), F.col("date_received"))
    flag = (
        F.when(days.isNull(), F.lit(INTERVAL_MISSING_DATE))
        .when(days < 0, F.lit(INTERVAL_NEGATIVE))
        .otherwise(F.lit(INTERVAL_OK))
    )
    return frame.withColumns({"days_to_referral": days.cast("int"), "referral_interval_flag": flag})


# --------------------------------------------------------------------- simple domains
def with_timely_response(frame: DataFrame) -> DataFrame:
    """Add ``timely_response`` (Yes/No, case-insensitive, to boolean) and ``timely_src``.

    Any other value, including a missing one, gives null and is counted as
    invalid by the quality report.
    """
    lowered = F.lower(F.col("timely"))
    parsed = F.when(lowered == "yes", F.lit(True)).when(lowered == "no", F.lit(False))
    return frame.withColumns({"timely_response": parsed, "timely_src": F.col("timely_raw")})


def _literal_map(mapping: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(item) for item in chain.from_iterable(mapping.items())])


def with_state(frame: DataFrame, state_categories: dict[str, str]) -> DataFrame:
    """Validate ``state`` against the reference codes.

    ``state`` becomes the upper-case two-letter code when it is a known code
    and null otherwise; ``state_src`` keeps the source text; ``state_category``
    is the category of the code (``state``, ``dc``, ``territory``,
    ``military``, ``other``), ``missing`` when the source is empty, or
    ``invalid`` when the value is not a known code.
    """
    candidate = F.upper(F.col("state"))
    category = F.try_element_at(_literal_map(state_categories), candidate)
    state_category = (
        F.when(candidate.isNull(), F.lit(STATE_MISSING))
        .when(category.isNull(), F.lit(STATE_INVALID))
        .otherwise(category)
    )
    return frame.withColumns(
        {
            "state_category": state_category,
            "state_src": F.col("state_raw"),
            "state": F.when(category.isNotNull(), candidate),
        }
    )


def with_zip_quality(frame: DataFrame) -> DataFrame:
    """Add ``zip_quality`` and ``zip3`` without touching ``zip_code``.

    ``full`` is five digits, ``masked3`` is three digits followed by ``XX``
    (the CFPB masks small ZIP areas), ``masked_all`` is ``XXXXX``, ``missing``
    is null and everything else is ``invalid``. ``zip3`` is the three-digit
    prefix of full and masked3 values.
    """
    zip_code = F.col("zip_code")
    quality = (
        F.when(zip_code.isNull(), F.lit(ZIP_MISSING))
        .when(zip_code.rlike(r"^[0-9]{5}$"), F.lit(ZIP_FULL))
        .when(zip_code.rlike(r"^[0-9]{3}XX$"), F.lit(ZIP_MASKED3))
        .when(zip_code == "XXXXX", F.lit(ZIP_MASKED_ALL))
        .otherwise(F.lit(ZIP_INVALID))
    )
    return frame.withColumns(
        {
            "zip_quality": quality,
            "zip3": F.when(quality.isin(ZIP_FULL, ZIP_MASKED3), F.substring(zip_code, 1, 3)),
        }
    )


def with_tags(frame: DataFrame, rules: CurationRules) -> DataFrame:
    """Add ``tags_src`` and one boolean per tag (the source joins tags with ``", "``)."""
    parts = F.split(F.col("tags"), re.escape(rules.tag_separator))

    def has(tag: str) -> Column:
        return F.coalesce(F.array_contains(parts, tag), F.lit(False))

    return frame.withColumns(
        {
            "tags_src": F.col("tags"),
            "tag_older_american": has(rules.tag_older_american),
            "tag_servicemember": has(rules.tag_servicemember),
        }
    )


def with_company_response(frame: DataFrame, rules: CurationRules) -> DataFrame:
    """Add ``company_response_std`` (nine fixed categories) and ``company_response_src``."""
    mapped = F.try_element_at(_literal_map(rules.company_response_mapping), F.col("company_response"))
    return frame.withColumns(
        {
            "company_response_std": F.coalesce(mapped, F.lit(rules.unknown_company_response_std)),
            "company_response_src": F.col("company_response_raw"),
        }
    )


def with_submitted_via(frame: DataFrame, rules: CurationRules) -> DataFrame:
    """Replace a missing ``submitted_via`` by the configured unknown label."""
    return frame.withColumn(
        "submitted_via", F.coalesce(F.col("submitted_via"), F.lit(rules.unknown_submitted_via))
    )


# --------------------------------------------------------------------------- taxonomy
def with_taxonomy(frame: DataFrame, rules: CurationRules) -> DataFrame:
    """Harmonise the legacy and current taxonomies (``config/taxonomy_mapping.yaml``).

    Keeps the source labels in ``*_src`` and adds ``product_std``,
    ``sub_product_std``, ``issue_group_std``, ``taxonomy_era``,
    ``taxonomy_anomaly`` and ``ambiguous_legacy``. The lookups are tiny, so
    they are broadcast. Helper flags: ``sub_product_unmapped`` (a non-null
    sub-product whose pair is not in the mapping), ``issue_unmapped`` (no
    issue group) and ``sub_issue_not_applicable`` (a null sub-issue on an
    issue that has none by design).
    """
    spark = frame.sparkSession
    sub_products = spark.createDataFrame(
        [
            (
                rule.product_src,
                rule.sub_product_src,
                rule.sub_product_std,
                rule.ambiguous_legacy,
                rule.taxonomy_anomaly,
            )
            for rule in rules.sub_product_rules
        ],
        "sp_product string, sp_sub_product string, sp_std string, sp_ambiguous boolean, sp_anomaly boolean",
    )
    issue_level = spark.createDataFrame(
        list(rules.issue_level_groups), "il_product string, il_issue string, il_group string"
    )
    sub_issue_level = spark.createDataFrame(
        list(rules.sub_issue_level_groups),
        "sl_product string, sl_issue string, sl_sub_issue string, sl_group string",
    )
    product, sub_product = F.col("product"), F.col("sub_product")
    issue, sub_issue = F.col("issue"), F.col("sub_issue")
    joined = (
        frame.join(
            F.broadcast(sub_products),
            (product == F.col("sp_product")) & (sub_product == F.col("sp_sub_product")),
            "left",
        )
        .join(
            F.broadcast(issue_level), (product == F.col("il_product")) & (issue == F.col("il_issue")), "left"
        )
        .join(
            F.broadcast(sub_issue_level),
            (product == F.col("sl_product"))
            & (issue == F.col("sl_issue"))
            & sub_issue.eqNullSafe(F.col("sl_sub_issue")),
            "left",
        )
    )
    is_current = product.isin(*rules.current_products)
    by_design = F.lit(rules.legacy_issues_have_no_sub_issue) & product.isin(*rules.legacy_products)
    if rules.current_issues_without_sub_issue:
        by_design = by_design | (is_current & issue.isin(*rules.current_issues_without_sub_issue))
    issue_group = F.coalesce(F.col("sl_group"), F.col("il_group"))
    anomalous_issue = F.coalesce(is_current & issue.isin(*rules.anomalous_issues), F.lit(False))
    result = joined.withColumns(
        {
            "product_src": product,
            "sub_product_src": sub_product,
            "issue_src": issue,
            "sub_issue_src": sub_issue,
            "product_std": F.lit(rules.product_std),
            "sub_product_std": F.coalesce(F.col("sp_std"), F.lit(rules.unknown_sub_product_std)),
            "issue_group_std": F.coalesce(issue_group, F.lit(rules.unmapped_issue_group_std)),
            "taxonomy_era": F.try_element_at(_literal_map(rules.taxonomy_era_by_product), product),
            "taxonomy_anomaly": F.coalesce(F.col("sp_anomaly"), F.lit(False)) | anomalous_issue,
            "ambiguous_legacy": F.coalesce(F.col("sp_ambiguous"), F.lit(False)),
            "sub_product_unmapped": sub_product.isNotNull() & F.col("sp_std").isNull(),
            "issue_unmapped": issue_group.isNull(),
            "sub_issue_not_applicable": sub_issue.isNull() & F.coalesce(by_design, F.lit(False)),
        }
    )
    return result.drop(*sub_products.columns, *issue_level.columns, *sub_issue_level.columns)


# --------------------------------------------------------------------------- pipeline
def apply_curation_rules(source: DataFrame, rules: CurationRules, *, as_of: date) -> DataFrame:
    """Apply every row-level rule to in-scope rows of the common source schema.

    The result has all curated columns except the two curation stamps, the
    helper flags and ``reject_reasons``. Rows are neither dropped nor
    de-duplicated here.
    """
    frame = normalise_source_fields(source, rules.null_tokens)
    frame = with_record_hash(frame)
    frame = with_hashed_values(frame)
    frame = with_parsed_complaint_id(frame)
    frame = with_parsed_dates(frame)
    frame = with_rejection_reasons(frame, as_of=as_of, earliest_valid=rules.earliest_valid_date_received)
    frame = with_time_parts(frame)
    frame = with_referral_interval(frame)
    frame = with_timely_response(frame)
    frame = with_state(frame, rules.state_categories)
    frame = with_zip_quality(frame)
    frame = with_tags(frame, rules)
    frame = with_company_response(frame, rules)
    frame = with_submitted_via(frame, rules)
    return with_taxonomy(frame, rules)


def is_rejected() -> Column:
    """Column that is true for rows carrying at least one rejection reason."""
    return F.size("reject_reasons") > 0


# ---------------------------------------------------------------------- deduplication
def deduplicate(frame: DataFrame) -> DataFrame:
    """Rank the versions of each ``complaint_id`` and label every row.

    The kept version is the one with the latest ``ingested_at``; on a tie
    ``api`` wins over ``full_csv``; on a further tie the greatest
    ``record_hash`` (and finally the greatest ``source_object``, which only
    orders byte-identical versions). Adds ``dedup_status``: ``kept``,
    ``exact_duplicate`` (same ``record_hash`` as the kept version),
    ``conflicting_duplicate`` (different content) or ``rejected`` (the row
    carries a rejection reason: it never competes and is never kept), and
    ``versions`` (how many valid versions of the identifier were seen).
    """
    rejected = is_rejected()
    by_id = Window.partitionBy("complaint_id")
    ranking = by_id.orderBy(
        rejected.asc(),
        F.col("ingested_at").desc_nulls_last(),
        F.when(F.col("source_system") == SOURCE_SYSTEM_API, 1).otherwise(0).desc(),
        F.col("record_hash").desc(),
        F.col("source_object").desc_nulls_last(),
    )
    ranked = frame.withColumns(
        {
            "dedup_rank": F.row_number().over(ranking),
            "kept_record_hash": F.first("record_hash").over(ranking),
            "versions": F.sum(F.when(rejected, 0).otherwise(1)).over(by_id).cast("int"),
        }
    )
    status = (
        F.when(rejected, F.lit(DEDUP_REJECTED))
        .when(F.col("dedup_rank") == 1, F.lit(DEDUP_KEPT))
        .when(F.col("record_hash") == F.col("kept_record_hash"), F.lit(DEDUP_EXACT))
        .otherwise(F.lit(DEDUP_CONFLICTING))
    )
    return ranked.withColumn("dedup_status", status).drop("dedup_rank")


def conflicting_field_counts(deduplicated: DataFrame) -> DataFrame:
    """Count, per source field, how often a removed conflicting version differs from the kept one.

    Returns one row per field (``field``, ``differing_versions``); a version
    that differs in several fields is counted once for each. Fields that the
    rules retype or overwrite (``state`` becomes the validated code, a missing
    ``submitted_via`` becomes ``Unknown``, dates are parsed) are compared on
    their ``<field>_hashed`` text, the value that entered ``record_hash``, so a
    version counted as conflicting always shows at least one differing field.
    """
    fields = [name for name in SOURCE_FIELDS if name != "complaint_id"]

    def hashed(name: str) -> Column:
        helper = f"{name}{HASHED_VALUE_SUFFIX}"
        return F.col(helper if helper in deduplicated.columns else name).cast("string")

    kept = deduplicated.where(F.col("dedup_status") == DEDUP_KEPT).select(
        "complaint_id", *[hashed(name).alias(f"kept_{name}") for name in fields]
    )
    removed = deduplicated.where(F.col("dedup_status") == DEDUP_CONFLICTING).select(
        "complaint_id", *[hashed(name).alias(name) for name in fields]
    )
    compared = removed.join(kept, "complaint_id")
    differs = [
        F.sum(F.when(F.col(name).eqNullSafe(F.col(f"kept_{name}")), 0).otherwise(1)).alias(name)
        for name in fields
    ]
    totals = compared.agg(*differs)
    pairs = F.explode(
        F.array(
            *[
                F.struct(F.lit(name).alias("field"), F.col(name).alias("differing_versions"))
                for name in totals.columns
            ]
        )
    )
    return totals.select(pairs.alias("pair")).select("pair.field", "pair.differing_versions")


# ---------------------------------------------------------------------------- curated
def select_curated(frame: DataFrame, *, curation_run_id: str, curated_at: datetime) -> DataFrame:
    """Project kept rows to the curated schema, stamped with the curation run."""
    stamp = curated_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    return frame.withColumns(
        {"curation_run_id": F.lit(curation_run_id), "curated_at": F.lit(stamp).cast("timestamp")}
    ).select(*CURATED_COLUMNS)
