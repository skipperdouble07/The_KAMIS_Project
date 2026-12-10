"""KAMIS market prices pipeline: extraction, staging load, Spark transform and data quality."""

EXPECTED_COLUMNS = (
    "Commodity",
    "Classification",
    "Grade",
    "Sex",
    "Market",
    "Wholesale",
    "Retail",
    "Supply Volume",
    "County",
    "Date",
)

STAGING_COLUMNS = (
    "commodity",
    "classification",
    "grade",
    "sex",
    "market",
    "wholesale",
    "retail",
    "supply_volume",
    "county",
    "date",
)
