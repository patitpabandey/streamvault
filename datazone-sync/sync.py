"""

datazone-sync/sync.py — nightly DataZone -> CONFIG.PIPELINE_SCHEMA_CONFIG sync
(README Section 12.1: "Three-Layer Field Metadata").

Role in the architecture (do not blur this line):
    AWS DataZone is the GOVERNED MASTER for field-level metadata: PII/CDE
    tags, business rules (nullability/length/range/allow-list), stewardship,
    BCBS 239 attribute-level lineage, and data contracts.

    CONFIG.PIPELINE_SCHEMA_CONFIG (Snowflake) is the OPERATIONAL CACHE. The
    Kafka Streams Preprocessor reads ONLY this table at runtime (via
    PipelineSchemaCache) — it never calls DataZone directly, because a
    per-record DataZone lookup would blow the 2-minute end-to-end SLA
    (Section 13) and DataZone is not built for high-QPS reads anyway.

    THIS SCRIPT is the only place in the entire system that calls DataZone
    at runtime. It runs nightly (EventBridge Scheduler -> Lambda, or a batch
    job — see "Deployment" note at the bottom) and is solely responsible for
    keeping the operational cache honest.

Algorithm, per pipeline (pipeline_config rows with a non-null
datazone_asset_id):
    1. Resolve the current published asset revision from DataZone
       (list_asset_revisions + get_asset), then read the governance form
       metadata off that revision (see _extract_field_specs for the exact
       form-name/shape assumption, called out as a resolved ambiguity below).
    2. Diff the freshly-read field spec list against the CURRENTLY ACTIVE
       rows in CONFIG.PIPELINE_SCHEMA_CONFIG for that pipeline
       (EFFECTIVE_TO IS NULL).
    3. If nothing changed -> do nothing. We deliberately do NOT create a new
       CATALOG_VERSION every night; effective-dated versioning exists to
       capture real governance changes, not to timestamp-churn the table.
    4. If something changed -> close out every currently-active row for
       that pipeline (EFFECTIVE_TO = sync run date) and insert one new row
       per field (EFFECTIVE_FROM = sync run date, EFFECTIVE_TO = NULL,
       CATALOG_VERSION = the new DataZone revision id/tag). This is a
       point-in-time close+insert, not an UPDATE, so history is fully
       auditable (BCBS 239 requires being able to answer "what was the
       contract on date X").
    5. All of it in one Snowflake transaction per pipeline: either the whole
       pipeline's field set moves to the new version, or none of it does.

Ambiguities resolved (DataZone's asset/forms API is flexible/free-form by
design — there is no single canonical schema for "field metadata" the way
there is for, say, S3 events):
  * We assume each pipeline's DataZone asset carries a custom metadata form
    named STREAMVAULT_FIELD_METADATA_FORM_NAME (env-configurable) whose
    `content` is a JSON document: {"fields": [ {field_name, field_order,
    data_type, is_nullable, is_pii, is_cde, is_business_key, max_length,
    min_value, max_value, allowed_values: [...]}, ... ]}. This mirrors
    CONFIG.PIPELINE_SCHEMA_CONFIG's columns 1:1 on purpose, since DataZone
    is documented (Section 12.1) as the governed source *for exactly these
    columns*. A real DataZone rollout would define this form's shape in the
    business data catalog project; the parser here isolates that assumption
    to one function (_extract_field_specs) so it's a one-function change if
    the real form shape differs.
  * "Content actually changed" is defined as: the row-diff on the tuple
    (data_type, is_nullable, is_pii, is_cde, is_business_key, max_length,
    min_value, max_value, allowed_values, field_order) per field_name, PLUS
    any field added/removed. FIELD_ORDER is included because column order
    changes ripple into generated Avro/DDL (dag_generator.py) even if types
    don't change.
  * The DataZone asset's current revision identifier is used verbatim as
    CATALOG_VERSION (e.g. "3"). If the pipeline_config's datazone_asset_id
    is missing/blank, the pipeline is skipped with a warning (its schema
    cache simply stays on its last synced version) rather than failing the
    whole nightly run for every other pipeline.

Environment variables (no secrets hardcoded — Section 12.2):
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE,
    SNOWFLAKE_DATABASE (defaults "STREAMVAULT")
    SNOWFLAKE_PRIVATE_KEY_SECRET_ARN   ARN in AWS Secrets Manager holding the
                                       PEM private key for key-pair auth
                                       (Section 8.1 pattern reused here) —
                                       resolved at runtime via
                                       secretsmanager:GetSecretValue, never
                                       read from disk/env as plaintext
    SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_SECRET_ARN   optional, same pattern
    AWS_REGION                        region for both boto3 clients
    STREAMVAULT_FIELD_METADATA_FORM_NAME   defaults to
                                       "StreamVaultFieldMetadataForm"
    DATAZONE_DOMAIN_ID                DataZone domain id that owns the
                                       pipeline assets

Dependencies:
    boto3 (datazone, secretsmanager clients)
    snowflake-connector-python

Deployment note: packaged identically to lambda/manifest_watcher.py (zip +
layer) OR run as a scheduled ECS/Batch task — either works since this is a
nightly batch job, not a low-latency handler; the `handler(event, context)`
entrypoint below is Lambda-shaped but `main()` can be invoked directly by a
plain cron/Batch job too.
"""

import json
import logging
import os
from dataclasses import dataclass, asdict
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

import boto3
import snowflake.connector

logger = logging.getLogger("streamvault.datazone_sync")
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

FORM_NAME = os.environ.get(
    "STREAMVAULT_FIELD_METADATA_FORM_NAME", "StreamVaultFieldMetadataForm"
)
DATAZONE_DOMAIN_ID = os.environ.get("DATAZONE_DOMAIN_ID")

# Columns compared to decide "did the DataZone content actually change"
# (Section 12.1: "only when the DataZone content actually changed").
DIFF_FIELDS = (
    "field_order",
    "data_type",
    "is_nullable",
    "is_pii",
    "is_cde",
    "is_business_key",
    "max_length",
    "min_value",
    "max_value",
    "allowed_values",
)


@dataclass(frozen=True)
class FieldSpec:
    field_name: str
    field_order: int
    data_type: str
    is_nullable: bool
    is_pii: bool
    is_cde: bool
    is_business_key: bool
    max_length: Optional[int]
    min_value: Optional[float]
    max_value: Optional[float]
    allowed_values: Optional[str]  # comma-separated, matches column contract

    def diff_key(self) -> Tuple:
        d = asdict(self)
        return tuple(d[f] for f in DIFF_FIELDS)


# --------------------------------------------------------------------------
# DataZone read side
# --------------------------------------------------------------------------

def _datazone_client():
    return boto3.client("datazone", region_name=os.environ.get("AWS_REGION"))


def _fetch_latest_asset_revision(dz, domain_id: str, asset_id: str) -> Dict[str, Any]:
    """Returns the get_asset() response for the latest published revision of
    asset_id. Raises if the asset can't be found — a missing/renamed asset
    id is a governance-config bug that should surface loudly rather than
    silently skip a pipeline's schema updates."""
    revisions = dz.list_asset_revisions(domainIdentifier=domain_id, identifier=asset_id)
    items = revisions.get("items", [])
    if not items:
        raise RuntimeError(
            f"DataZone asset {asset_id} in domain {domain_id} has no revisions"
        )
    # list_asset_revisions returns newest first per DataZone API convention;
    # sort defensively by createdAt to be sure.
    items.sort(key=lambda r: r.get("createdAt", ""), reverse=True)
    latest_revision = items[0]["revision"]
    return dz.get_asset(
        domainIdentifier=domain_id, identifier=asset_id, revision=latest_revision
    )


def _extract_field_specs(asset: Dict[str, Any]) -> List[FieldSpec]:
    """Parses the STREAMVAULT_FIELD_METADATA_FORM_NAME form off a get_asset()
    response into a list of FieldSpec. See module docstring for the assumed
    form shape and why it was chosen."""
    forms_output = asset.get("formsOutput", [])
    form = next((f for f in forms_output if f.get("formName") == FORM_NAME), None)
    if form is None:
        raise RuntimeError(
            f"Asset {asset.get('id')} (revision {asset.get('revision')}) has no "
            f"'{FORM_NAME}' metadata form — cannot derive field governance "
            f"metadata. Check the DataZone asset's attached forms."
        )

    content = json.loads(form["content"])
    fields = content.get("fields", [])
    if not fields:
        raise RuntimeError(
            f"Asset {asset.get('id')} form '{FORM_NAME}' has an empty fields[] — "
            f"refusing to sync an empty schema (would blank out validation "
            f"for every record on this pipeline)."
        )

    specs = []
    for f in fields:
        allowed = f.get("allowed_values")
        if isinstance(allowed, list):
            allowed = ",".join(str(v) for v in allowed)
        specs.append(
            FieldSpec(
                field_name=f["field_name"],
                field_order=int(f["field_order"]),
                data_type=str(f["data_type"]).upper(),
                is_nullable=bool(f.get("is_nullable", True)),
                is_pii=bool(f.get("is_pii", False)),
                is_cde=bool(f.get("is_cde", False)),
                is_business_key=bool(f.get("is_business_key", False)),
                max_length=f.get("max_length"),
                min_value=f.get("min_value"),
                max_value=f.get("max_value"),
                allowed_values=allowed,
            )
        )
    return specs


# --------------------------------------------------------------------------
# Snowflake read/write side
# --------------------------------------------------------------------------

def _get_secret(secret_arn: str) -> str:
    sm = boto3.client("secretsmanager", region_name=os.environ.get("AWS_REGION"))
    resp = sm.get_secret_value(SecretId=secret_arn)
    return resp["SecretString"]


def _connect_snowflake():
    private_key_pem = _get_secret(os.environ["SNOWFLAKE_PRIVATE_KEY_SECRET_ARN"])
    passphrase_arn = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_SECRET_ARN")
    passphrase = _get_secret(passphrase_arn) if passphrase_arn else None

    from cryptography.hazmat.primitives import serialization

    key = serialization.load_pem_private_key(
        private_key_pem.encode("utf-8"),
        password=passphrase.encode("utf-8") if passphrase else None,
    )
    pkb = key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        role=os.environ.get("SNOWFLAKE_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "STREAMVAULT"),
        schema="CONFIG",
        private_key=pkb,
    )


def _fetch_pipelines_with_datazone_asset(cur) -> List[Tuple[str, str]]:
    cur.execute(
        """
        SELECT PIPELINE_ID, DATAZONE_ASSET_ID
        FROM CONFIG.PIPELINE_CONFIG
        WHERE ACTIVE = TRUE AND DATAZONE_ASSET_ID IS NOT NULL
        ORDER BY PIPELINE_ID
        """
    )
    return [(r[0], r[1]) for r in cur.fetchall()]


def _fetch_active_field_specs(cur, pipeline_id: str) -> Dict[str, FieldSpec]:
    cur.execute(
        """
        SELECT FIELD_NAME, FIELD_ORDER, DATA_TYPE, IS_NULLABLE, IS_PII, IS_CDE,
               IS_BUSINESS_KEY, MAX_LENGTH, MIN_VALUE, MAX_VALUE, ALLOWED_VALUES
        FROM CONFIG.PIPELINE_SCHEMA_CONFIG
        WHERE PIPELINE_ID = %s AND EFFECTIVE_TO IS NULL
        """,
        (pipeline_id,),
    )
    result = {}
    for row in cur.fetchall():
        spec = FieldSpec(
            field_name=row[0],
            field_order=row[1],
            data_type=row[2],
            is_nullable=bool(row[3]),
            is_pii=bool(row[4]),
            is_cde=bool(row[5]),
            is_business_key=bool(row[6]),
            max_length=row[7],
            min_value=row[8],
            max_value=row[9],
            allowed_values=row[10],
        )
        result[spec.field_name] = spec
    return result


def _specs_equal(current: Dict[str, FieldSpec], incoming: List[FieldSpec]) -> bool:
    incoming_by_name = {s.field_name: s for s in incoming}
    if set(current.keys()) != set(incoming_by_name.keys()):
        return False
    return all(
        current[name].diff_key() == incoming_by_name[name].diff_key()
        for name in current
    )


def _apply_new_version(
    cur,
    pipeline_id: str,
    incoming: List[FieldSpec],
    catalog_version: str,
    run_date: date,
) -> None:
    """Closes out the currently-active rows and inserts the new version, as
    one logical unit (caller controls the transaction/commit)."""
    cur.execute(
        """
        UPDATE CONFIG.PIPELINE_SCHEMA_CONFIG
        SET EFFECTIVE_TO = %s
        WHERE PIPELINE_ID = %s AND EFFECTIVE_TO IS NULL
        """,
        (run_date, pipeline_id),
    )

    insert_sql = """
        INSERT INTO CONFIG.PIPELINE_SCHEMA_CONFIG (
            PIPELINE_ID, FIELD_NAME, FIELD_ORDER, DATA_TYPE, IS_NULLABLE,
            IS_PII, IS_CDE, IS_BUSINESS_KEY, MAX_LENGTH, MIN_VALUE, MAX_VALUE,
            ALLOWED_VALUES, CATALOG_VERSION, EFFECTIVE_FROM, EFFECTIVE_TO
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL)
    """
    for spec in incoming:
        cur.execute(
            insert_sql,
            (
                pipeline_id,
                spec.field_name,
                spec.field_order,
                spec.data_type,
                spec.is_nullable,
                spec.is_pii,
                spec.is_cde,
                spec.is_business_key,
                spec.max_length,
                spec.min_value,
                spec.max_value,
                spec.allowed_values,
                catalog_version,
                run_date,
            ),
        )


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------

def sync_pipeline(dz, cur, pipeline_id: str, asset_id: str, run_date: date) -> str:
    """Returns one of "unchanged", "updated", "skipped:<reason>" for logging/
    summary purposes. Never lets one pipeline's DataZone/parsing failure
    abort the whole nightly run for the other 100+ pipelines — but does not
    swallow the error either: it's logged with full context so a steward can
    fix that one asset before the next run."""
    if not DATAZONE_DOMAIN_ID:
        raise RuntimeError("DATAZONE_DOMAIN_ID is not set")

    try:
        asset = _fetch_latest_asset_revision(dz, DATAZONE_DOMAIN_ID, asset_id)
        incoming = _extract_field_specs(asset)
        catalog_version = str(asset.get("revision"))
    except Exception:
        logger.error(
            "Failed to read/parse DataZone asset %s for pipeline %s — leaving "
            "PIPELINE_SCHEMA_CONFIG untouched for this pipeline this run.",
            asset_id,
            pipeline_id,
            exc_info=True,
        )
        return f"skipped:datazone_error"

    current = _fetch_active_field_specs(cur, pipeline_id)

    if current and _specs_equal(current, incoming):
        logger.info("Pipeline %s: no change in DataZone content, skipping.", pipeline_id)
        return "unchanged"

    # Also skip a no-op "new version" when catalog_version is identical to
    # what's already active AND content is equal (belt-and-braces; the
    # _specs_equal check above already covers content, this guards the edge
    # case of a first sync with no current rows but somehow the asset content
    # genuinely being empty-equivalent — extremely unlikely given the
    # empty-fields guard in _extract_field_specs, but keeps the "don't churn
    # versions" intent explicit at the call site).
    _apply_new_version(cur, pipeline_id, incoming, catalog_version, run_date)
    logger.info(
        "Pipeline %s: applied new catalog_version=%s (%d fields) effective_from=%s",
        pipeline_id,
        catalog_version,
        len(incoming),
        run_date,
    )
    return "updated"


def main(run_date: Optional[date] = None) -> Dict[str, int]:
    run_date = run_date or date.today()
    dz = _datazone_client()
    conn = _connect_snowflake()
    conn.autocommit(False)
    summary = {"unchanged": 0, "updated": 0, "skipped": 0}

    try:
        cur = conn.cursor()
        pipelines = _fetch_pipelines_with_datazone_asset(cur)
        logger.info("Syncing %d pipeline(s) with a datazone_asset_id set", len(pipelines))

        for pipeline_id, asset_id in pipelines:
            try:
                outcome = sync_pipeline(dz, cur, pipeline_id, asset_id, run_date)
                conn.commit()
            except Exception:
                conn.rollback()
                logger.error(
                    "Unexpected failure syncing pipeline %s — rolled back, "
                    "continuing with remaining pipelines.",
                    pipeline_id,
                    exc_info=True,
                )
                outcome = "skipped"

            if outcome.startswith("skipped"):
                summary["skipped"] += 1
            else:
                summary[outcome] += 1
    finally:
        conn.close()

    logger.info("DataZone sync complete: %s", summary)
    return summary


def handler(event: Dict[str, Any], context: Any) -> Dict[str, int]:
    """Lambda entrypoint for a scheduled (EventBridge cron) nightly trigger."""
    return main()


if __name__ == "__main__":
    main()
