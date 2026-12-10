from collections import Counter

import pytest

from kamis_pipeline import EXPECTED_COLUMNS
from kamis_pipeline.extract import ExportValidationError, read_export
from tests.conftest import MAIZE, REPO, RICE, WHEAT_PAGES, make_xlsx


@pytest.mark.parametrize(
    "path, rows, min_date, max_date",
    [
        (WHEAT_PAGES[0], 3000, "2022-05-14", "2026-12-09"),
        (WHEAT_PAGES[1], 3000, "2011-03-14", "2022-05-13"),
        (WHEAT_PAGES[2], 926, "2008-01-07", "2011-03-14"),
        (RICE, 3000, "2024-08-25", "2026-12-09"),
        (MAIZE, 3000, "2025-06-21", "2026-12-09"),
    ],
)
def test_sample_exports_parse(path, rows, min_date, max_date):
    export = read_export(path)
    assert len(export.rows) == rows
    assert all(len(r) == len(EXPECTED_COLUMNS) for r in export.rows)
    assert (export.min_date, export.max_date) == (min_date, max_date)
    assert export.is_descending


def test_files_are_xlsx_despite_xls_extension():
    for path in WHEAT_PAGES + [RICE, MAIZE]:
        assert path.suffix == ".xls"
        assert path.read_bytes()[:4] == b"PK\x03\x04"


def test_values_are_raw_text():
    rice = read_export(RICE).rows
    assert rice[0] == ("Rice", "IRR", "-", "-", "Ahero", "165.00/Kg", "175.00/Kg", "35000", "Kisumu", "2026-12-09")
    wheat3 = read_export(WHEAT_PAGES[2]).rows
    # untrimmed retail placeholder and empty supply volume survive unchanged
    assert wheat3[0][6] == " - "
    assert all(r[7] is None for r in wheat3)


def test_wheat_duplicates_are_within_pages():
    pages = [read_export(p).rows for p in WHEAT_PAGES]
    total = sum(len(p) for p in pages)
    distinct_all = len(set(r for p in pages for r in p))
    within = sum(len(p) - len(set(p)) for p in pages)
    assert total == 6926
    assert total - distinct_all == 367
    assert within == 367


def test_rice_suspect_row_present():
    rows = read_export(RICE).rows
    nyakwere = [r for r in rows if r[4] == "Nyakwere" and r[9] == "2026-11-30"]
    assert nyakwere and nyakwere[0][5:7] == ("51.00/Kg", "175.00/Kg")


def test_rejects_non_xlsx():
    with pytest.raises(ExportValidationError, match="not an .xlsx"):
        read_export(REPO / "README.md")
    with pytest.raises(ExportValidationError, match="not an .xlsx"):
        read_export(b"<html>login required</html>")


def test_rejects_corrupt_zip():
    with pytest.raises(ExportValidationError, match="cannot open"):
        read_export(b"PK\x03\x04garbage")


def test_rejects_wrong_header():
    data = make_xlsx([EXPECTED_COLUMNS[:-1] + ("Day",), ("Wheat",) * 10])
    with pytest.raises(ExportValidationError, match="unexpected header"):
        read_export(data)


def test_rejects_extra_columns():
    data = make_xlsx([EXPECTED_COLUMNS, tuple("abcdefghij") + ("extra",)])
    with pytest.raises(ExportValidationError, match="beyond"):
        read_export(data)


def test_header_only_file_has_no_rows():
    export = read_export(make_xlsx([EXPECTED_COLUMNS]))
    assert export.rows == [] and export.min_date is None


def test_numeric_cells_rendered_as_text_and_blank_rows_skipped():
    data = make_xlsx([EXPECTED_COLUMNS, ("Beans", "-", "-", "-", "M", "1/Kg", "2/Kg", 12.5, "C", "2026-01-01"), (None,) * 10])
    rows = read_export(data).rows
    assert rows == [("Beans", "-", "-", "-", "M", "1/Kg", "2/Kg", "12.5", "C", "2026-01-01")]


def test_classification_values():
    assert Counter(r[1] for r in read_export(RICE).rows).keys() == {"IRR", "Sindano", "Pishori", "Yellow Maize"}
