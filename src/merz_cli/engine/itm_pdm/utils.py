from datetime import date, timedelta

from dateutil.relativedelta import relativedelta


def date_semester(dt: date) -> int:
    return ((dt.month - 1) // 6) + 1 


def parse_data_period(dt: date) -> str:
    return f"{dt.year}S{date_semester(dt)}"


def semester_start_date(dt: date) -> date:
    return date(dt.year, 1 if date_semester(dt) == 1 else 7, 1)


def semester_end_date(dt: date) -> date:
    d = date(dt.year, 6 if date_semester(dt) == 1 else 12, 28)
    m_end = d + timedelta(days=4)
    return m_end - timedelta(days=m_end.day)


def fiscal_year_start(dt: date) -> date:
    fy = dt + relativedelta(months=6)
    return date(fy.year - 1, 7, 1)


def fiscal_year_end(dt: date) -> date:
    fy = dt + relativedelta(months=6)
    return date(fy.year, 6, 30)


if __name__ == "__main__":
    test_dates =[date(2026, 7, 2), date(2025, 9, 22), date(2026, 4, 29), date(2027, 3, 14)]
    [print(x, semester_start_date(x), semester_end_date(x)) for x in test_dates]
