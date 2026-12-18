"""The Iceberg table for Silver pitches: schema, hidden partitioning, and the per-day write.

Iceberg concepts used here (docs/iceberg.md explains each one):
- **Schema with field IDs.** Every column has a permanent numeric id. Data files store the id, so renaming a
  column or adding one is a metadata change: no data file is rewritten.
- **Hidden partitioning.** The spec says "partition by month(game_date)". Writers derive the partition value from
  game_date; readers just filter on game_date and Iceberg prunes files. Nobody adds or queries a separate
  partition column, so the spec can change later without breaking queries.
- **Overwrite by filter.** A day's load replaces exactly that day's rows in one atomic catalog commit: rerunning a
  day is idempotent, like the Gold upsert. Within the month's partition, the overwrite deletes the files holding
  only that day, rewrites files that also hold other days without it (copy-on-write), then appends the new rows,
  all committed together, so readers never see the day missing.

Monthly, not daily, partitions: a day is ~3,900 pitches (~210 KB of Parquet), far below Iceberg's 512 MB target
file size; a month is ~5 MB and still prunes date filters (docs/iceberg.md, partition evolution).
"""

from datetime import date

import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import (
    DateType,
    DoubleType,
    ListType,
    LongType,
    NestedField,
    StringType,
)

# (name, type, required) in Silver's column order. The natural key and game_date are required.
_LONG, _DOUBLE, _STRING = LongType(), DoubleType(), StringType()
COLUMNS: list[tuple[str, object, bool]] = [
    ("game_pk", _LONG, True),
    ("game_date", DateType(), True),
    ("at_bat_number", _LONG, True),
    ("pitch_number", _LONG, True),
    ("pitcher", _LONG, False),
    ("batter", _LONG, False),
    ("fielder_2", _LONG, False),
    ("p_throws", _STRING, False),
    ("stand", _STRING, False),
    ("home_team", _STRING, False),
    ("away_team", _STRING, False),
    ("inning", _LONG, False),
    ("inning_topbot", _STRING, False),
    ("outs_when_up", _LONG, False),
    ("balls", _LONG, False),
    ("strikes", _LONG, False),
    ("home_score", _LONG, False),
    ("away_score", _LONG, False),
    ("bat_score", _LONG, False),
    ("post_bat_score", _LONG, False),
    ("on_1b", _LONG, False),
    ("on_2b", _LONG, False),
    ("on_3b", _LONG, False),
    ("pitch_type", _STRING, False),
    ("pitch_name", _STRING, False),
    ("release_speed", _DOUBLE, False),
    ("effective_speed", _DOUBLE, False),
    ("release_spin_rate", _DOUBLE, False),
    ("spin_axis", _DOUBLE, False),
    ("release_extension", _DOUBLE, False),
    ("release_pos_x", _DOUBLE, False),
    ("release_pos_z", _DOUBLE, False),
    ("pfx_x", _DOUBLE, False),
    ("pfx_z", _DOUBLE, False),
    ("plate_x", _DOUBLE, False),
    ("plate_z", _DOUBLE, False),
    ("sz_top", _DOUBLE, False),
    ("sz_bot", _DOUBLE, False),
    ("zone", _LONG, False),
    ("type", _STRING, False),
    ("description", _STRING, False),
    ("events", _STRING, False),
    ("bb_type", _STRING, False),
    ("launch_speed", _DOUBLE, False),
    ("launch_angle", _DOUBLE, False),
    ("launch_speed_angle", _LONG, False),
    ("hit_distance_sc", _DOUBLE, False),
    ("estimated_ba_using_speedangle", _DOUBLE, False),
    ("estimated_woba_using_speedangle", _DOUBLE, False),
    ("woba_value", _DOUBLE, False),
    ("woba_denom", _DOUBLE, False),
    ("babip_value", _DOUBLE, False),
    ("iso_value", _DOUBLE, False),
    ("delta_run_exp", _DOUBLE, False),
]
QC_FLAGS_ID = len(COLUMNS) + 1  # list<string>; its element needs an id of its own
KEY = ("game_pk", "at_bat_number", "pitch_number")


def pitch_schema() -> Schema:
    fields = [NestedField(i, name, typ, required=req) for i, (name, typ, req) in enumerate(COLUMNS, start=1)]
    fields.append(NestedField(QC_FLAGS_ID, "qc_flags", ListType(QC_FLAGS_ID + 1, StringType(), element_required=False)))
    ids = {name: i for i, (name, _, _) in enumerate(COLUMNS, start=1)}
    # identifier fields = the natural key; engines that do upserts/equality deletes use them.
    return Schema(*fields, identifier_field_ids=[ids[k] for k in KEY])


def month_spec(schema: Schema) -> PartitionSpec:
    """Hidden partitioning: one partition per month of game_date (partition field 'game_date_month')."""
    return PartitionSpec(
        PartitionField(
            source_id=schema.find_field("game_date").field_id,
            field_id=1000,
            transform=MonthTransform(),
            name="game_date_month",
        )
    )


def pitch_sort_order(schema: Schema) -> SortOrder:
    """Rows sorted by game and pitch within each file, so min/max statistics on game_pk are tight."""
    return SortOrder(*(SortField(source_id=schema.find_field(k).field_id, transform=IdentityTransform()) for k in KEY))


def create_table(catalog, identifier: str, location: str | None = None):
    """Open the table, creating it (and its namespace) only if it doesn't exist yet.

    Reads first instead of PyIceberg's create_*_if_not_exists, which try the create and catch "already exists":
    on Glue a create writes the new table's metadata.json to S3 before Glue refuses it, leaving an orphan file
    on every run, and creating a namespace would need glue:CreateDatabase, which the pipeline role doesn't have.
    """
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        pass
    namespace = identifier.rsplit(".", 1)[0]
    try:
        catalog.load_namespace_properties(namespace)
    except NoSuchNamespaceError:
        catalog.create_namespace(namespace)
    schema = pitch_schema()
    return catalog.create_table_if_not_exists(
        identifier,
        schema=schema,
        partition_spec=month_spec(schema),
        sort_order=pitch_sort_order(schema),
        location=location,
        properties={
            "format-version": "2",
            "write.parquet.compression-codec": "zstd",
            # Keep at most 20 old metadata.json files: each embeds the whole snapshot list, so with ~370 daily
            # snapshots 100 of them held 24 MB. Snapshots themselves are expired explicitly (maintenance).
            "write.metadata.delete-after-commit.enabled": "true",
            "write.metadata.previous-versions-max": "20",
        },
    )


def to_arrow(silver_day, table_schema: Schema) -> pa.Table:
    """A Silver day (pandas or Arrow) -> an Arrow table in the Iceberg table's schema.

    Columns the table has but Silver doesn't (added later by schema evolution) are left out: Iceberg writes them
    as null. Columns Silver has but the table doesn't are an error: the schema must evolve first.
    """
    arrow = silver_day if isinstance(silver_day, pa.Table) else pa.Table.from_pandas(silver_day, preserve_index=False)
    target = table_schema.as_arrow()
    extra = set(arrow.column_names) - set(target.names)
    if extra:
        raise ValueError(f"Silver has columns the Iceberg table doesn't: {sorted(extra)}; evolve the schema first")
    fields = [f for f in target if f.name in arrow.column_names]
    return arrow.select([f.name for f in fields]).cast(pa.schema(fields))


def write_day(table, day: date, silver_day, branch: str = "main", properties: dict | None = None) -> None:
    """Replace one game_date's rows with this Silver day in one commit (an empty day just deletes)."""
    data = to_arrow(silver_day, table.schema())
    props = {"pipeline.game-date": day.isoformat(), **(properties or {})}
    table.overwrite(data, overwrite_filter=EqualTo("game_date", day), snapshot_properties=props, branch=branch)


def read_day(table, day: date):
    """One game_date from main as a pandas frame shaped like a Silver Parquet day (None if the day is empty).

    Integer columns come back as nullable Int64, not float64: a column with nulls would otherwise turn 3 into
    3.0, which PostgreSQL's bigint COPY rejects.
    """
    import pandas as pd

    arrow = table.scan(row_filter=EqualTo("game_date", day.isoformat())).to_arrow()
    if arrow.num_rows == 0:
        return None
    return arrow.to_pandas(types_mapper={pa.int64(): pd.Int64Dtype()}.get)
