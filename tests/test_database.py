from unittest.mock import MagicMock, call

from app.database import SCHEMA_ADVISORY_LOCK, initialize_database


def test_initialize_database_locks_schema_setup_in_one_transaction() -> None:
    connection = MagicMock()
    pool = MagicMock()
    pool.connection.return_value.__enter__.return_value = connection

    initialize_database(pool)

    assert connection.execute.call_args_list[0] == call(SCHEMA_ADVISORY_LOCK)
    assert len(connection.execute.call_args_list) == 5
    pool.connection.assert_called_once_with()
