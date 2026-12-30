import pytest
import psycopg2

def test_real_postgres_conn(real_postgres_connection):
    cursor = None

    try:
        cursor = real_postgres_connection.cursor()
        cursor.execute("SELECT 1;") # Retruns 1 if Database is Connected Successfully
        result = cursor.fetchone()

        assert result[0] == 1

    except psycopg2.Error as e:
        pytest.fail(f"Database Query Failed: {e}")

    finally:
        if cursor:
            cursor.close()