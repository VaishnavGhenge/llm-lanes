"""Prints who spent what: python -m billing.report"""

import asyncio
import os

import asyncpg

SPENDING = """
SELECT user_name, provider || '/' || model AS model, count(*) AS answers,
       coalesce(sum(input_tokens), 0) AS input, coalesce(sum(output_tokens), 0) AS output,
       coalesce(sum(cost_usd), 0) AS cost, count(*) FILTER (WHERE cost_usd IS NULL) AS unknown
FROM usage_records
GROUP BY 1, 2
ORDER BY cost DESC, answers DESC
"""


async def report(database_url: str) -> None:
    connection = await asyncpg.connect(database_url)
    try:
        rows = await connection.fetch(SPENDING)
    finally:
        await connection.close()
    print(f"{'user':16}{'model':24}{'answers':>9}{'in':>10}{'out':>10}{'cost':>12}{'no cost':>9}")
    for r in rows:
        print(
            f"{r['user_name']:16}{r['model']:24}{r['answers']:>9}{r['input']:>10}{r['output']:>10}"
            f"{'$' + format(r['cost'], '.4f'):>12}{r['unknown']:>9}"
        )


if __name__ == "__main__":
    asyncio.run(report(os.environ["DATABASE_URL"]))
