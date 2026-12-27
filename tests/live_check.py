"""
Read-only connection check against the database configured in .env.

    python tests/live_check.py                  # method set in .env
    python tests/live_check.py --method tls     # TLS without wallet
    python tests/live_check.py --method auto    # TLS, then mTLS
    python tests/live_check.py --token          # OCI IAM token, no password

--token needs the OCI CLI: it runs "oci iam db-token get", which saves a
short-lived token in ~/.oci/db-token.
"""

import argparse
import asyncio
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from oracle_db_async import AsyncOracleDBLib
from oracle_db_lib import OracleDBError, OracleDBLib

TOKEN_DIR = Path.home() / ".oci" / "db-token"
QUERY = """
SELECT SYS_CONTEXT('USERENV', 'SESSION_USER') AS db_user,
       SYS_CONTEXT('USERENV', 'AUTHENTICATION_METHOD') AS authentication,
       SYS_CONTEXT('USERENV', 'NETWORK_PROTOCOL') AS protocol
FROM dual
"""


def oci_token(refresh):
    """Return (token, private key); the driver asks for a refresh on expiry."""
    if refresh or not (TOKEN_DIR / "token").exists():
        subprocess.run(["oci", "iam", "db-token", "get"], check=True, stdout=subprocess.DEVNULL)
    return (
        (TOKEN_DIR / "token").read_text().strip(),
        (TOKEN_DIR / "oci_db_key.pem").read_text().strip(),
    )


async def check_async(settings):
    async with AsyncOracleDBLib(**settings) as db:
        return db.active_connection_method, await db.execute_single_query(QUERY)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--method", choices=["auto", "tls", "mtls"])
    parser.add_argument("--port", type=int, help="override DB_PORT (TLS only)")
    parser.add_argument("--token", action="store_true", help="use an OCI IAM token")
    options = parser.parse_args()

    settings = {"connect_timeout": 10}
    if options.method:
        settings["connection_method"] = options.method
    if options.port:
        settings["port"] = options.port
    if options.token:
        settings["pool_options"] = {"access_token": oci_token}

    try:
        with OracleDBLib(**settings) as db:
            print("sync: ", db.active_connection_method, db.execute_single_query(QUERY))
        print("async:", *asyncio.run(check_async(settings)))
    except (OracleDBError, OSError, subprocess.CalledProcessError) as e:
        sys.exit(f"FAILED: {type(e).__name__}: {e}")
    print("OK")


if __name__ == "__main__":
    main()
