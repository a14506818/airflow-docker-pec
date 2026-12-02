"""信件排版：廠商／維修聯絡資訊合併欄、多行文字、短欄位不換行、空值顯示、欄寬"""
import re
from itertools import product

import pytest

from src.instrument_notify.config import CALIBRATION, CONTRACT, VENDOR_CONTACT
from src.instrument_notify.mailer import NOWRAP_COLS, WIDTH, build_html
from src.instrument_notify.report import sheets
from notify_factories import KINDS, TODAY, box, mail_item

VENDOR_DIV = '<div style="font-weight:bold;color:#1f2937;">{}</div>'
CONTACT_DIV = '<div style="color:#4b5563;font-size:11px;line-height:1.45;margin-top:2px;">{}</div>'


def td_of(html, content):
    """回傳內容剛好是 content 的 <td> 的 style 列表"""
    return re.findall(rf'<td[^>]*style="([^"]*)"[^>]*>{re.escape(content)}</td>', html)


def test_calibration_combines_vendor_and_contact_in_mail():
    html = build_html(CALIBRATION, box([mail_item(1, 20)]), TODAY)
    assert ">廠商／維修聯絡資訊</th>" in html
    assert ">維修聯絡資訊</th>" not in html and ">廠商</th>" not in html
    assert [c for c, _ in CALIBRATION.mail_columns] == [VENDOR_CONTACT, "Last_PR_No"]


def test_contract_has_no_vendor_or_repair_contact():
    html = build_html(CONTRACT, box([mail_item(1, 20)]), TODAY)
    assert "維修聯絡資訊" not in html and "岑祥" not in html


# 廠商 × 聯絡資訊 的所有組合：(原始值, 期望顯示) ；None 表示該段不出現
VENDORS = [("岑祥", "岑祥"), ("  瑞士商梅特勒托利多股份有限公司台灣分公司 ", "瑞士商梅特勒托利多股份有限公司台灣分公司"),
           ("<A&B>", "&lt;A&amp;B&gt;"), ("", None), (None, None), ("   ", None)]
CONTACTS = [
    ("張老闆\nTEL: +886-(03)2126700\n \n業務 <Peggy>", "張老闆<br>TEL: +886-(03)2126700<br>業務 &lt;Peggy&gt;"),
    ("王先生\r\n02-1234\r\n", "王先生<br>02-1234"),
    ("  單行 聯絡資訊  ", "單行 聯絡資訊"),
    ("\n \n", None), ("", None), (None, None),
]


@pytest.mark.parametrize("vendor,contact", list(product(VENDORS, CONTACTS)))
def test_vendor_contact_cell_matrix(vendor, contact):
    (v_raw, v_shown), (c_raw, c_shown) = vendor, contact
    html = build_html(CALIBRATION, box([mail_item(1, 20, Cal_Vendor_Name=v_raw, Repair_Contact=c_raw)]), TODAY)
    want = (VENDOR_DIV.format(v_shown) if v_shown else "") + (CONTACT_DIV.format(c_shown) if c_shown else "")
    styles = td_of(html, want or "—")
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
    assert re.search(r'<th align="left" width="140"[^>]*>儀器名稱</th>', full)
    assert re.search(r'<th align="left" width="230"[^>]*>廠商／維修聯絡資訊</th>', full)


def test_urgent_table_name_column_has_no_fixed_width():
    html = build_html(CALIBRATION, box([mail_item(1, 3)]), TODAY)
    urgent = html[html.index("需立即處理"):html.index("完整清單")]
    assert 'width="140"' not in urgent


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
    # Excel 仍分成兩欄，方便篩選
    assert "廠商" in labels and "維修聯絡資訊" in labels and "廠商／維修聯絡資訊" not in labels


def test_vendor_contact_keeps_other_cells_top_aligned_with_long_content():
    long_contact = "\n".join(f"第{n}行 聯絡資訊 0912-345-678" for n in range(8))
    html = build_html(CALIBRATION, box([mail_item(1, 3, Cal_Vendor_Name="瑞士商梅特勒托利多股份有限公司台灣分公司",
                                                  Repair_Contact=long_contact)]), TODAY)
    assert html.count("<br>") >= 7
    row = html[html.index("完整清單"):]
    row = row[row.index("<tr style=\"border-bottom"):]
    row = row[:row.index("</tr>")]
    assert all(s.startswith("vertical-align:top;") for s in re.findall(r'<td align="[a-z]+" style="([^"]*)"', row))
