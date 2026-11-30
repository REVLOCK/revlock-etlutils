"""Date columns of the RevRec output streams, and the rule that formats them (ECSAPP-161389).

format_dates used to guess date columns from the first value of each column. A date-like first
value in a name or ID column (for example an invoice number "2024-01-15") made it parse the whole
column, and every value that was not a date became empty. Now only known date columns are
formatted, one value at a time, and a value that is not an ISO date is kept as it is.
"""
import datetime
import re

import pandas as pd

# Standard date columns of each output stream, from the ETL code and the production snapshots.
# A tap adds its own typed date columns on top (for example Chargebee custom fields).
STANDARD_DATE_COLUMNS = {
    'RLOrderDetails': ('Order Start Date', 'Service Start Date', 'Service End Date', 'Transaction Date',
                       'Contract Start Date', 'Contract End Date', 'Min Service Start Date',
                       'Max Service End Date', 'Modification Date', 'Billing Start Date', 'Billing End Date'),
    'RLBillingSchedule': ('Billing Date', 'Contract Date'),
    'RLTax': ('Billing Date',),
    'RLProducts': ('Service Start Date', 'Service End Date', 'Contract Start Date', 'Contract End Date'),
    'RLExpenseDetails': ('Expense Date', 'Amortization Start Date', 'Amortization End Date'),
    'RLProfessionalServiceDelivery': ('Period', 'Service End Date'),
}

# YYYY-MM-DD, optionally followed by a time and a time zone.
ISO_DATE = re.compile(r'\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?')


def date_columns_for(stream, extra_columns=None):
    """The standard date columns of the stream plus the caller's own, without duplicates."""
    return list(dict.fromkeys([*STANDARD_DATE_COLUMNS.get(stream, ()), *(extra_columns or [])]))


def custom_date_columns(custom_fields, output_type=None):
    """Output names of the custom fields typed date or datetime. With output_type ('OrderDetails' or
    'Tax'), only fields whose target is None, that output or 'All' are returned, as in Chargebee's
    populate_selected_custom_fields."""
    columns = []
    for field in (custom_fields or {}).values():
        if not isinstance(field, dict) or field.get('type') not in ('date', 'datetime') or not field.get('name'):
            continue
        target = field.get('target')
        if output_type is None or target is None or output_type in target or 'All' in target:
            columns.append(field['name'])
    return columns


def format_date_column(series, format='%Y-%m-%d'):
    """format_date_value on every value of a column that is not a datetime column."""
    if not (pd.api.types.is_object_dtype(series) or pd.api.types.is_string_dtype(series)):
        return series  # numbers are never turned into dates
    if pd.api.types.infer_dtype(series, skipna=True) in ('string', 'empty'):
        # Text only (the usual case): the same rule, run on the whole column at once.
        is_iso = series.str.fullmatch(ISO_DATE.pattern, na=False)
        return series.where(~is_iso, series.str[:10])
    return series.map(lambda value: format_date_value(value, format))


def format_date_objects(series, format='%Y-%m-%d'):
    """Format the date objects in a column that is not a known date column, and leave its text alone.
    A concat of datetime rows with snapshot text leaves Timestamps in an object column; without this
    they would be written with a time ('2024-01-01 00:00:00'). Text is never parsed here, so a name or
    ID is never changed."""
    if not pd.api.types.is_object_dtype(series):
        return series
    if pd.api.types.infer_dtype(series, skipna=True) not in ('datetime', 'datetime64', 'date', 'mixed',
                                                              'mixed-integer'):
        return series
    return series.map(lambda value: format_date_value(value, format)
                      if isinstance(value, (datetime.datetime, datetime.date)) else value)


def format_date_value(value, format='%Y-%m-%d'):
    """An ISO date text keeps its first 10 characters and a date object is formatted.
    Anything else is returned unchanged. No time-zone maths: the source conversion owns that."""
    if isinstance(value, str):
        return value[:10] if ISO_DATE.fullmatch(value) else value
    if isinstance(value, (datetime.datetime, datetime.date)):
        # pandas NaT is a datetime that cannot be formatted; it becomes NaN, as in a datetime column.
        return float('nan') if value != value else value.strftime(format)
    return value
