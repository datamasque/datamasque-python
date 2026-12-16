from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field

from datamasque.client.models.connection import ConnectionId
from datamasque.client.models.ruleset import RulesetId
from datamasque.client.models.runs import RunId


class MaskLevel(Enum):
    """How well a ruleset masks a column."""

    unmasked = "unmasked"
    """Original values remain, or the analysis could not determine how the column is masked."""
    unimplemented = "unimplemented"
    """The Coverage Report does not yet support a mask or ruleset feature that the column uses."""
    verify_if_masked = "verify_if_masked"
    """
    Part of the original value remains, or some rows keep their original value.
    Check that this is acceptable.
    """
    masked = "masked"
    """No original values remain."""


class CoverageReasonCode(Enum):
    """Why a column has its mask level."""

    kept_length = "kept_length"
    """The masked value has the same length as the original."""
    kept_format = "kept_format"
    """
    The masked value has the same format as the original, such as the positions of letters, digits and separators.
    """
    kept_approximate_value = "kept_approximate_value"
    """The masked value is an approximation of the original value, such as an age, a year or a range."""
    kept_non_identifying_part = "kept_non_identifying_part"
    """A part of the original value is retained, but this part is not identifying information by itself."""
    kept_surrounding_text = "kept_surrounding_text"
    """Part of the value is masked, but text around it remains the same."""
    kept_time = "kept_time"
    """Some parts of each date and time, such as the time of day or the UTC offset, are retained."""
    kept_relation_to_other_rows = "kept_relation_to_other_rows"
    """Rows with equal values in the hash columns or hash sources get equal masked values."""
    assumes_safe_source = "assumes_safe_source"
    """
    The new values come from a source outside the ruleset, such as a seed file.
    The column is masked only if that source contains no sensitive data.
    """
    removed_all_rows = "removed_all_rows"
    """The ruleset removes every row of the table."""
    verify_partial_mask_acceptable = "verify_partial_mask_acceptable"
    """Some of the original characters of each value are not masked."""
    verify_skipped_rows_acceptable = "verify_skipped_rows_acceptable"
    """Some rows are not masked."""
    verify_secure_shuffle_acceptable = "verify_secure_shuffle_acceptable"
    """Each output is an original value of the column, and a row might retain its original value."""
    verify_numeric_bucket_width_one_acceptable = "verify_numeric_bucket_width_one_acceptable"
    """A value in a bucket with only one possible masked value is not changed."""
    kept_original_value = "kept_original_value"
    """The masked value is the original value, or an equivalent form."""
    not_covered_by_ruleset = "not_covered_by_ruleset"
    """The ruleset does not mask this column."""
    copied_unmasked_column = "copied_unmasked_column"
    """The masked value is the value of a different column that is not masked when the rule reads it."""
    ambiguous_schema = "ambiguous_schema"
    """More than one schema has the table, and the ruleset does not say which schema to use."""
    unimplemented = "unimplemented"
    """The Coverage Report does not yet support this mask or ruleset feature."""


class CoverageWarningCode(Enum):
    """What a Coverage Report warning is about."""

    columns_not_in_discovery_report = "columns_not_in_discovery_report"
    """
    The ruleset masks columns that the discovery run did not find.
    Run schema discovery again, or check that no other column is unmasked.
    """
    tables_not_found = "tables_not_found"
    """
    The ruleset masks tables that do not exist in the database.
    Check the tables have the correct names and schemas, and that the names are quoted appropriately.
    The ruleset may create these tables with `run_sql` or `build_temp_table`.
    """


class CoverageColumnName(BaseModel):
    """The name of a column in a Coverage Report."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    schema_name: Optional[str] = Field(alias="schema")  # "schema" is a reserved word in Pydantic
    """
    The schema, or `None` if the ruleset does not specify the schema
    and it could not be uniquely determined from the database.
    """
    table: str
    column: str


class CoverageColumn(CoverageColumnName):
    """How a ruleset masks one column."""

    level: MaskLevel
    reasons: list[CoverageReasonCode]


class CoverageWarning(BaseModel):
    """A problem that affects how far a Coverage Report can be relied on."""

    model_config = ConfigDict(extra="allow")

    code: CoverageWarningCode
    paths: list[str]
    """
    Where the warning applies.
    For `CoverageWarningCode.columns_not_in_discovery_report`, each column is listed as `schema.table.column`,
    or `table.column` when its `schema_name` is `None`.
    For `CoverageWarningCode.tables_not_found`, each table is listed verbatim from the ruleset.
    """


class CoveragePreview(BaseModel):
    """How a ruleset masks each column that a schema discovery run found."""

    model_config = ConfigDict(extra="allow")

    discovery_run: RunId
    connection: ConnectionId
    """The connection that the discovery run used."""
    resolved_at: datetime
    """When the server looked up the schemas of the ruleset's tables in the database."""
    ruleset: RulesetId
    level: MaskLevel
    """The worst mask level of the columns."""
    columns: list[CoverageColumn]
    not_in_discovery_report: list[CoverageColumnName]
    """Each column that the ruleset masks and the discovery run did not find. Each is also in `columns`."""
    warnings: list[CoverageWarning]
