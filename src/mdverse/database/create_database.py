"""Creates the MDverse DuckDB database using the provided SQL schema."""

from pathlib import Path

import click
import duckdb
import loguru

from mdverse.core.logger import create_logger


def create_database(
    db_path: Path, schema_path: Path, logger: "loguru.Logger" = loguru.logger
) -> None:
    """Create the MDverse database using the provided SQL schema.

    Parameters
    ----------
    db_path : Path
        Path to the DuckDB database file.
    schema_path : Path
        Path to the SQL schema file.
    logger : loguru.Logger, optional
        Logger for logging messages.
    """
    logger.info(f"Read SQL schema from {schema_path}.")
    schema_sql = schema_path.read_text(encoding="utf-8")
    with duckdb.connect(str(db_path)) as conn:
        conn.execute(schema_sql)
    logger.success(f"Database created at {db_path}.")


def list_tables(db_path: Path, logger: "loguru.Logger" = loguru.logger) -> None:
    """List tables in the DuckDB database.

    Parameters
    ----------
    db_path : Path
        Path to the DuckDB database file.
    logger : loguru.Logger, optional
        Logger for logging messages.
    """
    conn = duckdb.connect(db_path)
    results = conn.execute("SHOW TABLES").fetchall()
    conn.close()
    for row in results:
        logger.info(f"Table created: {row[0]}")


@click.command(
    help="Create the MDverse database.",
)
@click.option(
    "--db",
    "db_path",
    type=click.Path(exists=False, path_type=Path),
    required=True,
    help="Path to the DuckDB database file.",
)
@click.option(
    "--schema",
    "schema_path",
    type=click.Path(exists=True, file_okay=True, path_type=Path),
    required=True,
    help="Path to the SQL schema file.",
)
@click.option(
    "--vocab",
    "vocab_path",
    type=click.Path(exists=True, file_okay=True, path_type=Path),
    required=False,
    help="Path to the vocabulary SQL file (optional).",
)
def main(db_path: Path, schema_path: Path, vocab_path: Path | None) -> None:
    """Create database using the provided SQL schema.

    Parameters
    ----------
    db_path : Path
        Path to the DuckDB database file.
    schema_path : Path
        Path to the SQL schema file.
    vocab_path : Path | None
        Path to the SQL vocabulary file. If None, no vocabulary is inserted.
    """
    # Create logger.
    logger = create_logger(logpath=Path("logs/create_database.log"), level="INFO")
    # Log script name and docstring.
    logger.info(__file__)
    logger.info(__doc__)
    # Create the database using the provided schema.
    create_database(db_path=db_path, schema_path=schema_path, logger=logger)
    # Insert vocabulary from the provided SQL file if specified.
    if vocab_path is not None:
        logger.info(f"Read vocabulary SQL from {vocab_path}.")
        vocab_sql = vocab_path.read_text(encoding="utf-8")
        with duckdb.connect(str(db_path)) as conn:
            conn.execute(vocab_sql)
        logger.success(f"Vocabulary inserted into {db_path}.")
    list_tables(db_path=db_path, logger=logger)


if __name__ == "__main__":
    main()
