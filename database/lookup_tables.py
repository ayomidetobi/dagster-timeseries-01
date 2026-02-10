"""Lookup table management for the financial platform.

With S3 as the datalake, lookup tables are loaded from CSV → S3 Parquet control tables.
DuckDB views are created over S3 control tables for querying. This manager provides
CRUD operations for lookup data via DuckDB views and S3 control tables.
"""

import uuid
from typing import Any, Dict, List, Optional

from dagster import AssetExecutionContext

from dagster_quickstart.resources import DuckDBResource
from dagster_quickstart.utils.constants import (
    CODE_BASED_LOOKUPS,
    DB_COLUMNS,
    S3_CONTROL_LOOKUP,
    S3_PARQUET_FILE_NAME,
)
from dagster_quickstart.utils.duckdb_helpers import (
    build_union_all_query_for_lookup_tables,
    create_or_update_duckdb_view,
    create_temp_table_from_query,
    unregister_temp_table,
)
from dagster_quickstart.utils.duckdb.view_operations import build_unified_lookup_view_sql
from dagster_quickstart.utils.exceptions import (
    DatabaseQueryError,  # noqa: F401  # Used in docstrings
)
from database.ddl import (
    UNIFIED_LOOKUP_QUERY_ALL,
    UNIFIED_LOOKUP_QUERY_BY_CODE,
    UNIFIED_LOOKUP_QUERY_BY_ID,
    UNIFIED_LOOKUP_QUERY_BY_NAME,
    UNIFIED_LOOKUP_QUERY_EXISTS,
    UNIFIED_LOOKUP_QUERY_SEARCH,
)
from dagster_quickstart.utils.helpers import (
    build_full_s3_path,
    build_s3_control_table_path,
    write_to_s3_control_table,
)
from database.utils import DatabaseResource, query_to_dict


class LookupTableManager:
    """Manager for lookup table CRUD operations.

    With S3 as the datalake, lookup tables are immutable and versioned in S3 Parquet files.
    DuckDB views are created over S3 control tables for querying. This manager provides:
    - READ operations: Query lookup data via DuckDB views
    - CREATE/UPDATE operations: Create/update DuckDB views over S3 control tables
    - SAVE operations: Save lookup tables to S3 control tables

    Note: Lookup data is loaded from CSV files via the `load_lookup_tables_from_csv` asset,
    which uses the save and create/update methods in this manager.
    """

    def __init__(self, database: DatabaseResource):
        """Initialize with database resource (DuckDB).

        Args:
            database: Database resource instance (DuckDBResource) with views over S3 control tables
        """
        self.database = database

    def _map_canonical_to_expected_columns(
        self, lookup_type: str, canonical_record: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Map canonical lookup table format to expected column names.

        The unified lookupTables view has canonical format: lookup_id, lookup_type, code, name
        This method maps it to the expected column names for each lookup type.

        Args:
            lookup_type: Type of lookup (e.g., "asset_class")
            canonical_record: Record from unified lookupTables view

        Returns:
            Dictionary with mapped column names
        """
        id_column, name_column = DB_COLUMNS[lookup_type]
        mapped_record = {
            id_column: canonical_record.get("lookup_id"),
            "lookup_type": canonical_record.get("lookup_type"),
        }

        if lookup_type in CODE_BASED_LOOKUPS:
            # Code-based lookups: map code and name to code_field and name_field
            code_field, name_field, _ = CODE_BASED_LOOKUPS[lookup_type]
            mapped_record[code_field] = canonical_record.get("code")
            mapped_record[name_field] = canonical_record.get("name")
        else:
            # Simple lookups: map name to name_column
            mapped_record[name_column] = canonical_record.get("name")

        return mapped_record

    def _get_lookup_by_name(self, lookup_type: str, name: str) -> Optional[Dict[str, Any]]:
        """Generic method to get a lookup record by name.

        Queries unified lookupTables view over S3 control table.

        Args:
            lookup_type: Type of lookup (e.g., "asset_class")
            name: Name to search for

        Returns:
            Dictionary with record data or None if not found
        """
        # Query unified lookupTables view, filtering by lookup_type and name
        # Map canonical 'name' column to expected name_column
        query = UNIFIED_LOOKUP_QUERY_BY_NAME.strip()
        result = self.database.execute_query(query, parameters=[lookup_type, name])
        record = query_to_dict(result)
        
        # Map canonical columns (code, name) to expected column names
        if record:
            return self._map_canonical_to_expected_columns(lookup_type, record)
        return None

    def _get_lookup_by_id(self, lookup_type: str, record_id: int) -> Optional[Dict[str, Any]]:
        """Generic method to get a lookup record by ID.

        Queries unified lookupTables view over S3 control table.

        Args:
            lookup_type: Type of lookup (e.g., "asset_class")
            record_id: ID to search for

        Returns:
            Dictionary with record data or None if not found
        """
        # Query unified lookupTables view, filtering by lookup_type and lookup_id
        query = UNIFIED_LOOKUP_QUERY_BY_ID.strip()
        result = self.database.execute_query(query, parameters=[lookup_type, record_id])
        record = query_to_dict(result)
        
        # Map canonical columns (code, name) to expected column names
        if record:
            return self._map_canonical_to_expected_columns(lookup_type, record)
        return None

    # Asset Class methods
    def get_asset_class_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get asset class by name."""
        return self._get_lookup_by_name("asset_class", name)

    # Product Type methods
    def get_product_type_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get product type by name."""
        return self._get_lookup_by_name("product_type", name)

    # Sub Asset Class methods
    def get_sub_asset_class_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get sub-asset class by name."""
        return self._get_lookup_by_name("sub_asset_class", name)

    # Data Type methods
    def get_data_type_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get data type by name."""
        return self._get_lookup_by_name("data_type", name)

    # Structure Type methods
    def get_structure_type_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get structure type by name."""
        return self._get_lookup_by_name("structure_type", name)

    # Market Segment methods
    def get_market_segment_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get market segment by name."""
        return self._get_lookup_by_name("market_segment", name)

    # Field Type methods
    def get_field_type_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get field type by name."""
        return self._get_lookup_by_name("field_type", name)

    def get_field_type_by_id(self, field_type_id: int) -> Optional[Dict[str, Any]]:
        """Get field type by ID.

        Args:
            field_type_id: Field type ID to lookup

        Returns:
            Dictionary with field type data or None if not found
        """
        return self._get_lookup_by_id("field_type", field_type_id)

    # Ticker Source methods
    def get_ticker_source_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get ticker source by name."""
        return self._get_lookup_by_name("ticker_source", name)

    def get_ticker_source_by_code(self, code: str) -> Optional[Dict[str, Any]]:
        """Get ticker source by code."""
        query = UNIFIED_LOOKUP_QUERY_BY_CODE.strip()
        result = self.database.execute_query(query, parameters=["ticker_source", code])
        record = query_to_dict(result)
        if record:
            return self._map_canonical_to_expected_columns("ticker_source", record)
        return None

    # Region methods
    def get_region_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get region by name."""
        return self._get_lookup_by_name("region", name)

    # Currency methods
    def get_currency_by_code(self, code: str) -> Optional[Dict[str, Any]]:
        """Get currency by code."""
        query = UNIFIED_LOOKUP_QUERY_BY_CODE.strip()
        result = self.database.execute_query(query, parameters=["currency", code])
        record = query_to_dict(result)
        if record:
            return self._map_canonical_to_expected_columns("currency", record)
        return None

    # Term methods
    def get_term_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        """Get term by name."""
        return self._get_lookup_by_name("term", name)

    # Tenor methods
    def get_tenor_by_code(self, code: str) -> Optional[Dict[str, Any]]:
        """Get tenor by code."""
        query = UNIFIED_LOOKUP_QUERY_BY_CODE.strip()
        result = self.database.execute_query(query, parameters=["tenor", code])
        record = query_to_dict(result)
        if record:
            return self._map_canonical_to_expected_columns("tenor", record)
        return None

    # Country methods
    def get_country_by_code(self, code: str) -> Optional[Dict[str, Any]]:
        """Get country by code."""
        query = UNIFIED_LOOKUP_QUERY_BY_CODE.strip()
        result = self.database.execute_query(query, parameters=["country", code])
        record = query_to_dict(result)
        if record:
            return self._map_canonical_to_expected_columns("country", record)
        return None

    # Generic CRUD functions for querying lookup tables

    def get_all_lookup_values(
        self, lookup_type: str, order_by: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Get all lookup values for a given lookup type.

        Queries unified lookupTables view over S3 control table.

        Args:
            lookup_type: Type of lookup (e.g., "asset_class")
            order_by: Optional column name to order by (defaults to name column)

        Returns:
            List of dictionaries with lookup record data
        """
        # Determine order by column (use canonical 'code' or 'name' for ordering)
        if order_by:
            # Map expected column name to canonical column name
            if lookup_type in CODE_BASED_LOOKUPS:
                code_field, name_field, _ = CODE_BASED_LOOKUPS[lookup_type]
                if order_by == code_field:
                    order_col = "code"
                elif order_by == name_field:
                    order_col = "name"
                else:
                    order_col = "code"
            else:
                _, name_column = DB_COLUMNS[lookup_type]
                if order_by == name_column:
                    order_col = "name"
                else:
                    order_col = "name"
        elif lookup_type in CODE_BASED_LOOKUPS:
            order_col = "code"
        else:
            order_col = "name"

        query = UNIFIED_LOOKUP_QUERY_ALL.format(order_by_column=order_col).strip()
        result = self.database.execute_query(query, parameters=[lookup_type])

        if result is None or result.empty:
            return []

        # Map canonical columns to expected column names
        records = result.to_dict("records")
        return [self._map_canonical_to_expected_columns(lookup_type, record) for record in records]

    def lookup_exists(self, lookup_type: str, value: str, by_code: bool = False) -> bool:
        """Check if a lookup value exists.

        Args:
            lookup_type: Type of lookup (e.g., "asset_class")
            value: Value to check (name or code)
            by_code: If True, search by code field; if False, search by name field

        Returns:
            True if lookup value exists, False otherwise
        """
        if by_code and lookup_type in CODE_BASED_LOOKUPS:
            # Search by code in unified lookupTables view
            query = UNIFIED_LOOKUP_QUERY_EXISTS.format(column_name="code").strip()
            result = self.database.execute_query(query, parameters=[lookup_type, value])
            record = query_to_dict(result)
            return record is not None
        else:
            result = self._get_lookup_by_name(lookup_type, value)
            return result is not None

    def get_lookup_by_code_or_name(self, lookup_type: str, value: str) -> Optional[Dict[str, Any]]:
        """Get lookup record by code or name (tries code first, then name).

        Useful for code-based lookups where you're not sure if the value is a code or name.

        Args:
            lookup_type: Type of lookup (e.g., "currency")
            value: Code or name to search for

        Returns:
            Dictionary with record data or None if not found
        """
        # Try code first if it's a code-based lookup
        if lookup_type in CODE_BASED_LOOKUPS:
            query = UNIFIED_LOOKUP_QUERY_BY_CODE.strip()
            result = self.database.execute_query(query, parameters=[lookup_type, value])
            record = query_to_dict(result)
            if record:
                return self._map_canonical_to_expected_columns(lookup_type, record)

        # Fall back to name
        return self._get_lookup_by_name(lookup_type, value)

    def search_lookup_values(
        self, lookup_type: str, search_term: str, limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Search lookup values by name or code (partial match).

        Args:
            lookup_type: Type of lookup (e.g., "asset_class")
            search_term: Search term to match against (will be escaped for SQL safety)
            limit: Maximum number of results to return

        Returns:
            List of dictionaries with matching lookup records
        """
        # Escape search term to prevent SQL injection
        # Replace single quotes with two single quotes (SQL escape)
        escaped_term = search_term.replace("'", "''")
        search_pattern = f"%{escaped_term}%"

        # Build search query - search in canonical 'name' and 'code' columns
        if lookup_type in CODE_BASED_LOOKUPS:
            where_clause = "WHERE lookup_type = ? AND (name LIKE ? OR code LIKE ?)"
            order_col = "code"
            params = [lookup_type, search_pattern, search_pattern]
        else:
            where_clause = "WHERE lookup_type = ? AND name LIKE ?"
            order_col = "name"
            params = [lookup_type, search_pattern]

        query = UNIFIED_LOOKUP_QUERY_SEARCH.format(
            where_clause=where_clause, order_by_column=order_col, limit=limit
        ).strip()
        result = self.database.execute_query(query, parameters=params)

        if result is None or result.empty:
            return []

        # Map canonical columns to expected column names
        records = result.to_dict("records")
        return [self._map_canonical_to_expected_columns(lookup_type, record) for record in records]

    # CRUD Operations for S3 Control Tables

    def save_lookup_tables_to_s3(
        self,
        duckdb: DuckDBResource,
        all_lookup_temp_tables: Dict[str, str],
        version_date: str,
        context: Optional[AssetExecutionContext] = None,
    ) -> str:
        """Save all lookup table data to a unified S3 control table (versioned, immutable).

        Saves all lookup types (asset_class, product_type, etc.) to a single unified
        S3 Parquet file with canonical format: lookup_type, code, name.
        This is similar to how meta_series is stored - one unified table, not separate
        tables for each lookup type.

        Uses UNION ALL to combine all lookup tables in SQL, no pandas involved.
        All lookup types are saved to a single S3 path: control/lookup/data.parquet

        Args:
            duckdb: DuckDB resource with S3 access.
            all_lookup_temp_tables: Dictionary mapping lookup_type -> temp table name.
            version_date: Version date in YYYY-MM-DD format.
            context: Optional Dagster execution context for logging.

        Returns:
            Relative S3 path to the unified control table file.

        Raises:
            DatabaseQueryError: If write operation fails.
        """
        relative_path = build_s3_control_table_path(
            S3_CONTROL_LOOKUP, version_date, S3_PARQUET_FILE_NAME
        )

        if not all_lookup_temp_tables:
            if context:
                context.log.warning("No lookup data to write")
            return ""

        combined_query = build_union_all_query_for_lookup_tables(duckdb, all_lookup_temp_tables)
        if not combined_query:
            if context:
                context.log.warning("No lookup data to write")
            return ""

        combined_temp_table = f"_temp_combined_lookup_{uuid.uuid4().hex}"

        try:
            create_temp_table_from_query(duckdb, combined_temp_table, combined_query, context)

            count_query = f"SELECT COUNT(*) as cnt FROM {combined_temp_table}"
            count_result = duckdb.execute_query(count_query)
            row_count = (
                count_result.iloc[0]["cnt"]
                if count_result is not None and not count_result.empty
                else 0
            )

            if context:
                context.log.info(
                    f"Writing {row_count} total lookup records to S3 control table",
                    extra={
                        "s3_path": relative_path,
                        "version": version_date,
                        "lookup_types": list(all_lookup_temp_tables.keys()),
                    },
                )

            select_query = f"SELECT * FROM {combined_temp_table}"
            write_to_s3_control_table(
                duckdb=duckdb,
                relative_path=relative_path,
                select_query=select_query,
                ordering_column="lookup_type",
                context=context,
            )
            if context:
                context.log.info(
                    "Successfully wrote all lookup tables to S3 control table",
                    extra={"s3_path": relative_path, "version": version_date},
                )
            return relative_path
        finally:
            unregister_temp_table(duckdb, combined_temp_table, context)

    def create_or_update_views(
        self,
        duckdb: DuckDBResource,
        version_date: str,
        context: Optional[AssetExecutionContext] = None,
    ) -> None:
        """Create or update unified DuckDB view over S3 control table for all lookup tables.

        Creates a single unified view (lookupTables) similar to metaSeries, containing all
        lookup types in one table instead of separate views for each lookup type.

        Args:
            duckdb: DuckDB resource with S3 access.
            version_date: Version date in YYYY-MM-DD format.
            context: Optional Dagster execution context for logging.

        Raises:
            DatabaseQueryError: If view creation fails.
        """
        relative_path = build_s3_control_table_path(
            S3_CONTROL_LOOKUP, version_date, S3_PARQUET_FILE_NAME
        )
        full_s3_path = build_full_s3_path(duckdb, relative_path)

        # Create unified lookup table view (single view for all lookup types)
        view_sql = build_unified_lookup_view_sql(duckdb, full_s3_path, context)

        create_or_update_duckdb_view(
            duckdb=duckdb,
            view_name="lookupTables",
            view_sql=view_sql,
            context=context,
        )

        if context:
            context.log.info(
                f"Created/updated unified lookupTables view pointing to S3 control table version {version_date}"
            )
