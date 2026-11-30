"""Regenerate the tiny NAICS .xlsx fixtures:  python tests/fixtures/reference/make_naics_fixtures.py

Each file mimics the real Census layout for one edition:
  - header "Seq. No." / "<year> NAICS US   Code" / "<year> NAICS US Title"
  - a "31-33" sector range code, 6-digit codes stored as numbers, and a blank footer row
  - 2017/2022 titles flagged with a trailing "T" (e.g. "Soybean FarmingT")
  - the 2022 sheet has a title row above the header (the parser must search for the header)
"""
from pathlib import Path

from openpyxl import Workbook

HERE = Path(__file__).parent

ROWS = [
    (1, "11", "Agriculture, Forestry, Fishing and Hunting"),
    (2, 111110, "Soybean Farming"),
    (3, "31-33", "Manufacturing"),
    (4, 336411, "Aircraft Manufacturing"),
    (5, 541330, "Engineering Services"),
]


def make(year, flag_t, title_row):
    wb = Workbook()
    ws = wb.active
    if title_row:
        ws.append([f"{year} NAICS Codes and Titles"])
    ws.append(["Seq. No.", f"{year} NAICS US   Code", f"{year} NAICS US Title"])
    for seq, code, title in ROWS:
        if flag_t and code in (111110, 336411):
            title += "T"
        ws.append([seq, code, title])
    ws.append([None, None, None])  # blank footer row, must be dropped
    wb.save(HERE / f"naics_{year}.xlsx")


if __name__ == "__main__":
    make(2007, flag_t=False, title_row=False)
    make(2012, flag_t=False, title_row=False)
    make(2017, flag_t=True, title_row=False)
    make(2022, flag_t=True, title_row=True)
    print("wrote", sorted(p.name for p in HERE.glob("naics_*.xlsx")))
