"""Report the content of the MDverse database and document its schema."""

from datetime import datetime
from pathlib import Path

import click
import duckdb
from loguru import logger

from mdverse.core.logger import create_logger


def print_tables_report(conn: duckdb.DuckDBPyConnection) -> None:
    """Log the number of columns and rows of each table.

    Parameters
    ----------
    conn : duckdb.DuckDBPyConnection
        Connection to the DuckDB database.
    """
    header = f"{'Table':<30} {'Columns':>8} {'Rows':>12}"
    separator = "-" * len(header)
    logger.info("Content of each table:")
    logger.info(separator)
    logger.info(header)
    logger.info(separator)
    total_rows = 0
    for (name,) in conn.execute("SHOW TABLES").fetchall():
        table = conn.table(name)
        number_of_rows = table.count("*").fetchall()[0][0]
        total_rows += number_of_rows
        logger.info(f"{name:<30} {len(table.columns):>8} {number_of_rows:>12,}")
    logger.info(separator)
    logger.info(f"{'Total':<30} {'':>8} {total_rows:>12,}")
    logger.info(separator)


def print_data_sources_report(conn: duckdb.DuckDBPyConnection) -> None:
    """Log the number of datasets and files of each data source.

    Parameters
    ----------
    conn : duckdb.DuckDBPyConnection
        Connection to the DuckDB database.
    """
    # ROLLUP adds a last row with the total of all data sources.
    rows = conn.execute("""
        SELECT
            COALESCE(d.data_source_label, 'Total'),
            COUNT(DISTINCT d.dataset_id),
            COALESCE(MIN(d.date_created)[:10], 'N/A'),
            COALESCE(MAX(d.date_created)[:10], 'N/A'),
            COUNT(f.file_id),
            COALESCE(SUM(f.size_in_bytes), 0) / 1024 ** 3
        FROM datasets d
        LEFT JOIN files f ON f.dataset_id = d.dataset_id
        GROUP BY ROLLUP (d.data_source_label)
        ORDER BY d.data_source_label NULLS LAST
    """).fetchall()
    header = (
        f"{'Data source':<20} {'Datasets':>10} {'First dataset':>14} "
        f"{'Last dataset':>14} {'Files':>12} {'Size (GB)':>12}"
    )
    separator = "-" * len(header)
    logger.info("Datasets and files per data source:")
    logger.info(separator)
    logger.info(header)
    logger.info(separator)
    for source, datasets, first_date, last_date, files, size in rows:
        # Separate the total from the data sources.
        if source == "Total" and len(rows) > 1:
            logger.info(separator)
        logger.info(
            f"{source:<20} {datasets:>10,} {first_date:>14} "
            f"{last_date:>14} {files:>12,} {size:>12,.0f}"
        )
    logger.info(separator)


def print_files_report(conn: duckdb.DuckDBPyConnection) -> None:
    """Log datasets without files and a random example of GROMACS .mdp file.

    Parameters
    ----------
    conn : duckdb.DuckDBPyConnection
        Connection to the DuckDB database.
    """
    datasets = conn.execute("""
        SELECT data_source_label, id_in_data_source
        FROM datasets
        WHERE dataset_id NOT IN (SELECT dataset_id FROM files)
        ORDER BY ALL
    """).fetchall()
    logger.info(f"Number of datasets without files: {len(datasets):,}")
    for source, dataset_id in datasets:
        logger.info(f"  {source}: {dataset_id}")

    mdp_files = conn.execute("""
        SELECT
            COUNT(*) OVER (),
            f.name,
            COALESCE(archive.name, 'N/A'),
            d.data_source_label,
            d.url_in_data_source
        FROM files f
        JOIN datasets d ON d.dataset_id = f.dataset_id
        LEFT JOIN files archive ON archive.file_id = f.parent_zip_file_id
        WHERE f.file_type_label = 'mdp'
        ORDER BY random()
        LIMIT 1
    """).fetchall()
    # The query returns no row when there is no .mdp file.
    number_of_mdp_files = mdp_files[0][0] if mdp_files else 0
    logger.info(f"Number of .mdp files: {number_of_mdp_files:,}")
    for _, name, archive, source, url in mdp_files:
        logger.info(f"  Random example: {name} (zip file: {archive})")
        logger.info(f"  Dataset: {source}, {url}")


def save_schema_diagram(conn: duckdb.DuckDBPyConnection, out_path: Path) -> None:
    """Save the database schema as a Mermaid diagram in a Markdown file.

    Parameters
    ----------
    conn : duckdb.DuckDBPyConnection
        Connection to the DuckDB database.
    out_path : Path
        Path to the output Markdown file.
    """
    lines = ["```mermaid", "erDiagram"]
    # Describe each table with its columns.
    for (name,) in conn.execute("SHOW TABLES").fetchall():
        table = conn.table(name)
        lines.append(f"    {name} {{")
        for column, data_type in zip(table.columns, table.types, strict=True):
            lines.append(f"        {str(data_type).lower()} {column}")
        lines.append("    }")
    # Link tables with foreign keys.
    # "||" means exactly one parent, "|o" an optional parent (nullable column)
    # and "o{" any number of children.
    foreign_keys = conn.execute("""
        SELECT
            fk.referenced_table,
            IF(col.is_nullable, '|o--o{', '||--o{'),
            fk.table_name,
            col.column_name
        FROM duckdb_constraints() fk
        JOIN duckdb_columns() col
            ON col.table_oid = fk.table_oid
            AND col.column_name = fk.constraint_column_names[1]
        WHERE fk.constraint_type = 'FOREIGN KEY'
        ORDER BY ALL
    """).fetchall()
    for parent, symbol, child, column in foreign_keys:
        lines.append(f'    {parent} {symbol} {child} : "{column}"')
    lines.append("```\n")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")
    logger.success(f"Database schema saved to {out_path}.")


@click.command(help="Report the content of the MDverse database.")
@click.option(
    "--db",
    "db_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    required=True,
    help="Path to the DuckDB database file.",
)
@click.option(
    "--schema-outpath",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Path to save the database schema (e.g. docs/database_schema.md).",
)
def main(db_path: Path, schema_outpath: Path | None) -> None:
    """Report the content of the database and save its schema if requested.

    Parameters
    ----------
    db_path : Path
        Path to the DuckDB database file.
    schema_outpath : Path | None
        Path to the output Markdown file. If None, the schema is not saved.
    """
    create_logger("logs/report_database.log")
    logger.info("MDverse Database Report")
    logger.info(f"Timestamp: {datetime.now():%Y-%m-%d %H:%M:%S}")
    logger.info(f"Path: {db_path}")
    logger.info("")
    with duckdb.connect(db_path, read_only=True) as conn:
        print_tables_report(conn)
        logger.info("")
        print_data_sources_report(conn)
        logger.info("")
        print_files_report(conn)
        if schema_outpath:
            save_schema_diagram(conn, schema_outpath)


if __name__ == "__main__":
    main()
