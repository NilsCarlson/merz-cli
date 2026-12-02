import datetime

from dateutil import relativedelta


def parse_quarter(d: datetime.date) -> int:
    return ((d.month - 1) // 3) + 1


def parse_semester(d: datetime.date) -> int:
    return ((d.month - 1) // 6) + 1


def parse_data_period(d: datetime.date) -> str:
    return f"{d.year}S{parse_semester(d)}"


def parse_fiscal_quarter(d: datetime.date) -> int:
    return parse_quarter(d + relativedelta.relativedelta(months=6))


def parse_fiscal_semester(d: datetime.date) -> int:
    return parse_semester(d + relativedelta.relativedelta(months=6))


def parse_fiscal_year(d: datetime.date) -> int:
    return (d + relativedelta.relativedelta(months=6)).year


def actual_semester(d: datetime.date) -> str:
    m = d.month
    assert m <= 12, f"month: `{m}`, must be less than 13"
    assert m >= 1, f"month: `{m}`, must be greater than 0"

    s = (m + 5) // 6
    return f"FY{d.year}S{s}"


def actual_quarter(d: datetime.date) -> str:
    m = d.month
    assert m <= 12, f"month: `{m}`, must be less than 13"
    assert m >= 1, f"month: `{m}`, must be greater than 0"

    q = (m + 2) // 3
    return f"FY{d.year}Q{q}"


def quarter_add(q: int, x: int) -> int:
    assert q >= 1, f"quarter must be greater than or equal 1, q: {q}"
    assert q <= 4, f"quarter must be less than or equal 4, q: {q}"

    idx = q - 1
    new_idx = idx + x

    return (new_idx % 4) + 1
