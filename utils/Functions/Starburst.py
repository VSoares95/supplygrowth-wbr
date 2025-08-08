import trino
from contextlib import contextmanager


@contextmanager
def trino_client_techops_jenkins(secret: dict) -> trino.dbapi.Connection:
    """ Connect to Trino DB in a techops jenkins script.

    Args:
        secret: starburst secret as a dict

    Returns:
        Trino DBAPI connection.
    """
    def _trino_dbapi_connect():
        """
        Inner function to connect to Starburst and handle the retries with backoff
        :return:
        """

        conn_details = {
            'host': secret['host'],
            'port': secret.get('port', 443),
            'http_scheme': secret.get('http_scheme', 'https'),
            'auth': trino.auth.BasicAuthentication(secret['username'], secret['password'])
        }
        # Create a connection to Starburst by run a simple query
        with trino.dbapi.connect(**conn_details) as conn:
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchall()

        #  Store the secret in the cache because it's expensive to get it
        return conn

    yield _trino_dbapi_connect()

