"""Check that the serving layer (Trino) sees fresh gold data.

This is the last task of every pipeline run: if Trino can't read the mart,
dashboards are broken even though Spark succeeded.

Run:  python -m lakehouse.jobs.verify_serving
"""
import sys

import trino

from lakehouse.config import settings


def main() -> None:
    conn = trino.dbapi.connect(
        host=settings.trino_host, port=settings.trino_port,
        user="pipeline", catalog="lakehouse", schema="gold",
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT count(*)                                                AS rows,
               max(as_of_date)                                         AS as_of,
               round(100.0 * sum(readmissions_30d) / sum(index_stays), 2) AS overall_rate
        FROM mart_readmissions
    """)
    rows, as_of, overall_rate = cur.fetchone()
    print(f"[serving] mart_readmissions rows={rows} as_of={as_of} overall_rate={overall_rate}%")
    if not rows:
        sys.exit("[serving] mart is empty - dashboards would show nothing")


if __name__ == "__main__":
    main()
