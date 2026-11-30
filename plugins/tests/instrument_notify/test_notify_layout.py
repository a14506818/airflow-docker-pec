"""信件排版：維修聯絡資訊欄位、多行文字、短欄位不換行、空值顯示、欄寬"""
import re

import pytest

from src.instrument_notify.config import CALIBRATION, CONTRACT
from src.instrument_notify.mailer import NOWRAP_COLS, WIDTH, build_html
from src.instrument_notify.report import sheets
from notify_factories import KINDS, TODAY, box, mail_item


def td_of(html, content):
    """回傳內容剛好是 content 的 <td> 的 style 列表"""
    return re.findall(rf'<td[^>]*style="([^"]*)"[^>]*>{re.escape(content)}</td>', html)


def test_calibration_has_repair_contact_instead_of_vendor():
    html = build_html(CALIBRATION, box([mail_item(1, 20)]), TODAY)
    assert ">維修聯絡資訊</th>" in html and "廠商" not in html
    assert [label for _, label in CALIBRATION.columns] == ["維修聯絡資訊", "上次 PR"]


def test_contract_has_no_repair_contact():
    html = build_html(CONTRACT, box([mail_item(1, 20)]), TODAY)
    assert "維修聯絡資訊" not in html


@pytest.mark.parametrize("raw,shown", [
    ("張老闆\nTEL: +886-(03)2126700\n \n業務 <Peggy>", "張老闆<br>TEL: +886-(03)2126700<br>業務 &lt;Peggy&gt;"),
    ("王先生\r\n02-1234\r\n", "王先生<br>02-1234"),
    ("  單行 聯絡資訊  ", "單行 聯絡資訊"),
    ("\n \n", "—"),
    ("", "—"),
    (None, "—"),
])
def test_repair_contact_multiline(raw, shown):
    html = build_html(CALIBRATION, box([mail_item(1, 20, Repair_Contact=raw)]), TODAY)
    styles = td_of(html, shown)
    assert len(styles) == 1
    assert "word-break:break-word" in styles[0] and "nowrap" not in styles[0]


def test_multiline_only_applies_to_repair_contact():
    html = build_html(CALIBRATION, box([mail_item(1, 20, Instrument_Name="A\nB", Last_PR_No="1\n2")]), TODAY)
    assert "A<br>B" not in html and "1<br>2" not in html


@pytest.mark.parametrize("kind", KINDS)
def test_short_columns_do_not_wrap(kind):
    item = mail_item(1, 3, Asset_No="161670000530", Due_Date="2026/11/14", Role="組保管人代收",
                     Last_PR_No="202611190002", Ariba_Contract_No="3200006895", BPM_Contract_FormNo="244500800")
    html = build_html(kind, box([item]), TODAY)
    shown_cols = {"Asset_No", "Due_Date", "Role"} | {c for c, _ in kind.columns}
    for col in shown_cols & NOWRAP_COLS:
        styles = td_of(html, item[col])
        assert styles and all("white-space:nowrap" in s for s in styles), col
    # 剩餘天數
    assert all("white-space:nowrap" in s for s in td_of(html, "3"))
    # 儀器名稱可以換行
    name_styles = re.findall(r'<td[^>]*style="([^"]*)"[^>]*>儀器1', html)
    assert name_styles and all("nowrap" not in s for s in name_styles)


@pytest.mark.parametrize("kind", KINDS)
def test_headers_never_wrap(kind):
    html = build_html(kind, box([mail_item(1, 3)]), TODAY)
    headers = re.findall(r"<th[^>]*>", html)
    assert headers and all("white-space:nowrap" in h for h in headers)


def test_column_widths_for_long_text_columns():
    html = build_html(CALIBRATION, box([mail_item(1, 20)]), TODAY)
    full = html[html.index("完整清單"):]
    assert re.search(r'<th align="left" width="150"[^>]*>儀器名稱</th>', full)
    assert re.search(r'<th align="left" width="190"[^>]*>維修聯絡資訊</th>', full)


def test_urgent_table_name_column_has_no_fixed_width():
    html = build_html(CALIBRATION, box([mail_item(1, 3)]), TODAY)
    urgent = html[html.index("需立即處理"):html.index("完整清單")]
    assert 'width="150"' not in urgent


@pytest.mark.parametrize("kind", KINDS)
def test_blank_asset_no_shows_dash_in_every_table(kind):
    html = build_html(kind, box([mail_item(1, 3, Asset_No="")]), TODAY)
    expected = 2 if kind.split_urgent else 1  # 需立即處理 + 完整清單
    # 固資編號空白 → 「—」；欄位只有 Asset_No 是空的，其餘欄位都有值
    assert len(td_of(html, "—")) == expected


@pytest.mark.parametrize("kind", KINDS)
def test_cells_are_top_aligned(kind):
    """維修聯絡資訊多行時，同列其他欄位對齊上方"""
    html = build_html(kind, box([mail_item(1, 3), mail_item(2, 20)]), TODAY)
    data_cells = re.findall(r'<td align="(?:left|right)" style="([^"]*)"', html)
    assert data_cells and all(s.startswith("vertical-align:top;") for s in data_cells)


def test_mail_width():
    assert WIDTH == 760
    html = build_html(CALIBRATION, box([mail_item(1, 3)]), TODAY)
    assert f'<table width="{WIDTH}"' in html


def test_excel_uses_repair_contact():
    labels = [label for _, label in dict((t, c) for t, _, c in sheets(CALIBRATION))["通知清單"]]
    assert "維修聯絡資訊" in labels and "廠商" not in labels
