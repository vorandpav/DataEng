def gold_sql(support: int) -> str:
    support = int(support)
    return f"""
    WITH singles AS (
      SELECT skill AS skills, 1 AS stack_size, salary_net
      FROM local.silver.vacancies
      LATERAL VIEW explode(skills) e AS skill
    ),
    pairs AS (
      SELECT concat_ws('|', sort_array(array(a, b))) AS skills, 2 AS stack_size, salary_net
      FROM local.silver.vacancies
      LATERAL VIEW posexplode(skills) e1 AS i, a
      LATERAL VIEW posexplode(skills) e2 AS j, b
      WHERE i < j
    ),
    triples AS (
      SELECT concat_ws('|', sort_array(array(a, b, c))) AS skills, 3 AS stack_size, salary_net
      FROM local.silver.vacancies
      LATERAL VIEW posexplode(skills) e1 AS i, a
      LATERAL VIEW posexplode(skills) e2 AS j, b
      LATERAL VIEW posexplode(skills) e3 AS k, c
      WHERE i < j AND j < k
    ),
    unioned AS (
      SELECT * FROM singles
      UNION ALL
      SELECT * FROM pairs
      UNION ALL
      SELECT * FROM triples
    ),
    grouped AS (
      SELECT
        skills,
        stack_size,
        count(*) AS vacancies,
        count(salary_net) AS with_salary,
        percentile(salary_net, 0.5) AS med
      FROM unioned
      GROUP BY skills, stack_size
    )
    SELECT
      skills,
      CAST(stack_size AS INT) AS stack_size,
      CAST(vacancies AS BIGINT) AS vacancies,
      CAST(with_salary AS BIGINT) AS with_salary,
      CASE
        WHEN with_salary >= {support} THEN CAST(med AS DOUBLE)
        ELSE CAST(NULL AS DOUBLE)
      END AS median_salary
    FROM grouped
    """
