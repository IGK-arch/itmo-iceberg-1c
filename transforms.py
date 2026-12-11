"""Spark expressions for the 1C segment, salary validation and stack aggregation."""
from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F

COLUMNS = ('source', 'vacancy_id', 'status', 'snapshot_date', 'published_at', 'area',
           'employer_id', 'name', 'role', 'salary_from', 'salary_to', 'currency', 'gross',
           'experience', 'schedule', 'employment', 'key_skills')
KEYS = ['stack_size', 'skill_1', 'skill_2', 'skill_3']
COUNTS = ['vacancies', 'salary_vacancies']


def rates(spark, path):
    changes = spark.read.csv(str(path), header=True, schema='date DATE, currency STRING, rub_per_unit DECIMAL(14,8)')
    days = changes.groupBy('currency').agg(F.min('date').alias('first')).select(
        'currency', F.explode(F.sequence('first', F.lit('2024-09-30').cast('date'))).alias('date'))
    window = Window.partitionBy('currency').orderBy('date').rowsBetween(Window.unboundedPreceding, 0)
    return days.join(changes, ['currency', 'date'], 'left').withColumn(
        'rub_per_unit', F.last('rub_per_unit', ignorenulls=True).over(window))


def typed_segment(raw):
    title = F.col('name')
    raw = raw.where(
        (F.col('role') == 'Программист, разработчик') &
        title.rlike('(?iu)1[сc]') &
        title.rlike('(?iu)программист|разработчик|developer|programmer') &
        ~title.rlike(r'(?iu)битрикс|bitrix|java[\s-]+developer'))
    skills = F.transform(F.split(F.coalesce('key_skills', F.lit('')), ';'),
                         lambda s: F.lower(F.regexp_replace(s, r'(?U)^\s+|\s+$', '')))
    return raw.withColumn(
        'bad_salary_format', F.expr("""
            (trim(salary_from) <> '' AND try_cast(salary_from AS DECIMAL(16,4)) IS NULL)
            OR (trim(salary_to) <> '' AND try_cast(salary_to AS DECIMAL(16,4)) IS NULL)
        """)).withColumns({
            'published_at': F.expr('try_cast(published_at AS DATE)'),
            'snapshot_date': F.expr('try_cast(snapshot_date AS DATE)'),
            'salary_from': F.expr('try_cast(salary_from AS DECIMAL(16,4))'),
            'salary_to': F.expr('try_cast(salary_to AS DECIMAL(16,4))'),
            'gross': F.when(F.lower('gross') == 'true', F.lit(True)).when(F.lower('gross') == 'false', F.lit(False)),
            'currency': F.upper(F.trim('currency')),
            'skills': F.array_sort(F.array_distinct(F.filter(skills, lambda s: s != ''))),
        }).drop('key_skills')


def cleaned(raw, spark, rates_path, as_of):
    segment = typed_segment(raw)
    # Missing identifiers prevent joining or counting distinct vacancies reliably.
    missing_key = F.exists(F.array('source', 'vacancy_id', 'name', 'role'),
                           lambda x: x.isNull() | (F.trim(x) == ''))
    # A missing or future publication date cannot produce a meaningful month partition.
    invalid_date = F.col('published_at').isNull() | (F.col('published_at') > F.lit(as_of))
    # The snapshot date must parse and cannot precede publication.
    invalid_snapshot = (F.col('snapshot_date').isNull() |
                        (F.col('snapshot_date') < F.col('published_at')) |
                        (F.col('snapshot_date') > F.lit(as_of)))
    # Empty tokens and repeated skills would either invent stacks or count one vacancy twice.
    invalid_skills = ((F.size('skills') != F.size(F.array_distinct('skills'))) |
                      F.exists('skills', lambda s: (s == '') | s.isNull()))
    # Duplicate (source, vacancy_id) rows would inflate every stack from that vacancy.
    duplicate = F.count('*').over(Window.partitionBy('source', 'vacancy_id')) > 1
    valid_upper = F.col('salary_to').isNull() | (F.col('salary_to') > 0)
    valid_lower = F.col('salary_from').isNull() | (F.col('salary_from') > 0)
    ordered = F.coalesce(F.col('salary_from') <= F.col('salary_to'), F.lit(True))
    # Reject malformed or reversed bounds rather than silently using the other endpoint.
    segment = segment.withColumns({
        'qa_missing_key': missing_key, 'qa_date': invalid_date, 'qa_snapshot_date': invalid_snapshot,
        'qa_skills': invalid_skills, 'qa_duplicate': duplicate,
        'qa_bad_bounds': F.coalesce('bad_salary_format', F.lit(False)) | ~(valid_upper & valid_lower & ordered),
    }).drop('bad_salary_format').withColumn(
        'fx_currency', F.when(F.col('currency') == 'BYR', 'BYN').otherwise(F.col('currency')))
    fx = rates(spark, rates_path).alias('fx')
    segment = segment.join(F.broadcast(fx), (segment.fx_currency == fx.currency) &
                           (segment.published_at == fx.date), 'left').drop(fx.date, fx.currency)
    rate = F.when(F.col('currency').isin('RUR', 'RUB'), F.lit(1)).otherwise(F.col('rub_per_unit'))
    lo, hi = F.col('salary_from'), F.col('salary_to')
    midpoint = F.coalesce((lo + hi) / 2, lo, hi)
    rub = (midpoint * rate).cast('decimal(23,10)')
    # Model 12 equal monthly payments for 2023-2024. The 15% rate applies to the excess only.
    year_income = 12 * rub
    annual_tax = F.least(year_income, F.lit(5_000_000)) * F.lit(Decimal('0.13')) + F.greatest(
        year_income - 5_000_000, F.lit(0)) * F.lit(Decimal('0.15'))
    net = F.round(F.when(F.col('gross'), rub - annual_tax / 12).otherwise(rub), 2).cast('decimal(18,2)')
    # Unknown gross, currency with no dated FX rate and implausible NET stay out of the median.
    # Keep the vacancy and its skills so a salary problem cannot distort demand counts.
    salary_issue = (F.when(F.col('qa_bad_bounds'), 'invalid_bounds')
                    .when(midpoint.isNull(), 'missing')
                    .when(F.col('gross').isNull(), 'unknown_gross')
                    .when(rate.isNull(), 'unknown_currency')
                    .when(F.col('gross') & ~F.year('published_at').isin(2023, 2024), 'unsupported_tax_year')
                    .when(net.isNull() | ~net.between(10_000, 2_000_000), 'outside_range')
                    .otherwise('ok'))
    return segment.withColumn('salary_status', salary_issue).withColumn(
        'salary_net_rub', F.when(F.col('salary_status') == 'ok', net)).withColumn(
        'fx_to_rub', rate).drop('fx_currency', 'rub_per_unit')


def hw3_salary():
    lo, hi = F.col('salary_from'), F.col('salary_to')
    return F.when((F.col('currency') == 'RUR') & (~F.col('gross')) &
                  (lo.isNull() | (lo > 0)) & (hi.isNull() | (hi > 0)) &
                  (lo.isNull() | hi.isNull() | (lo <= hi)), F.coalesce((lo + hi) / 2, lo, hi))


def stack_stats(frame):
    frame = frame.select('skills', 'salary_net_rub', hw3_salary().alias('salary_hw3'))
    one = F.transform('skills', lambda a: F.array(a))
    two = F.flatten(F.transform('skills', lambda a, i: F.transform(
        F.slice('skills', i + 2, F.size('skills')), lambda b: F.array(a, b))))
    three = F.flatten(F.flatten(F.transform('skills', lambda a, i: F.transform(
        F.slice('skills', i + 2, F.size('skills')), lambda b, j: F.transform(
            F.slice('skills', i + j + 3, F.size('skills')), lambda c: F.array(a, b, c))))))
    long = frame.select('salary_net_rub', 'salary_hw3', F.explode(F.concat(one, two, three)).alias('stack'))
    long = long.select(
        'salary_net_rub', 'salary_hw3', F.size('stack').alias('stack_size'),
        *[F.element_at('stack', i).alias(f'skill_{i}') for i in (1, 2, 3)])
    return long.groupBy(*KEYS).agg(
        F.count('*').alias('vacancies'), F.count('salary_net_rub').alias('salary_vacancies'),
        F.median('salary_net_rub').cast('double').alias('median_net'),
        F.count('salary_hw3').alias('salary_vacancies_hw3'),
        F.median('salary_hw3').cast('double').alias('median_hw3'))


def with_threshold(stats, support):
    return stats.select(*KEYS, *COUNTS,
                        F.when(F.col('salary_vacancies') >= support, F.col('median_net')).alias('median_salary'))
