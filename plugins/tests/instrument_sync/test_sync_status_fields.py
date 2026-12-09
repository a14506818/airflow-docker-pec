"""
取得日期／停用日期／是否啟用（SAP AKTIV、DEAKT）
這三欄以 SAP 為準，SAP 空值也要寫回（NULL／'Y'），和其他欄位的「空值不覆蓋」不同
"""
from datetime import date, datetime
from itertools import product

import pytest

from src.instrument_sync.config import RFC_PARAMS, STATUS_COLUMNS, WRITABLE_COLUMNS
from src.instrument_sync.report import SHEETS, summary_rows
from src.instrument_sync.rules import (
    SapValidationError, active_flag, check_sap_columns, normalize_sap_rows, sap_date,
)
from test_rules import TODAY, master_row, run, sap_row


# RFC 參數與白名單 ---------------------------------------------------------------------------------
def test_pi_date_is_blank_so_deactivated_assets_are_returned():
    assert RFC_PARAMS["PI_DATE"] == ""
    assert RFC_PARAMS["PI_FLAG"] == "X"


def test_status_columns_are_whitelisted():
    assert set(STATUS_COLUMNS) == {"Acquisition_Date", "Deactivate_Date", "is_Active"}
    assert set(STATUS_COLUMNS) <= WRITABLE_COLUMNS
    assert "Reg_Type" not in WRITABLE_COLUMNS


# sap_date ------------------------------------------------------------------------------------------
@pytest.mark.parametrize("value,expected", [
    ("20240911", "2024-09-11"), (" 20240911 ", "2024-09-11"),
    ("2024-09-11", "2024-09-11"), ("2024-09-11 00:00:00", "2024-09-11"),
    (date(2024, 9, 11), "2024-09-11"), (datetime(2024, 9, 11, 13, 5), "2024-09-11"),
    ("", None), ("   ", None), (None, None), ("00000000", None), ("0000-00-00", None),
])
def test_sap_date(value, expected):
    assert sap_date(value) == expected


@pytest.mark.parametrize("value", ["2024/13/01", "20240231", "abc", "2024", "99999999"])
def test_sap_date_rejects_bad_values(value):
    with pytest.raises(SapValidationError, match="日期格式錯誤"):
        sap_date(value)


def test_normalize_converts_dates_and_reports_asset_on_error():
    row = {"ANLN1": "A1", "TXT50": "x", "AKTIV": "20240911", "DEAKT": "00000000"}
    n = normalize_sap_rows([row])[0]
    assert (n["AKTIV"], n["DEAKT"]) == ("2024-09-11", "")
    with pytest.raises(SapValidationError, match="A1 的 DEAKT"):
        normalize_sap_rows([dict(row, DEAKT="2024/99/99")])


@pytest.mark.parametrize("missing", [["AKTIV"], ["DEAKT"], ["AKTIV", "DEAKT"]])
def test_old_rfc_without_date_columns_is_rejected(missing):
    raw = {"ANLN1": "A1", "TXT50": "x", "AKTIV": "20240911", "DEAKT": ""}
    for f in missing:
        del raw[f]
    with pytest.raises(SapValidationError, match="缺少欄位"):
        check_sap_columns([raw])


def test_check_columns_passes_with_new_rfc_and_empty_result():
    check_sap_columns([{"ANLN1": "A1", "AKTIV": "", "DEAKT": ""}])
    check_sap_columns([])  # 0 筆由 validate_sap_rows 處理


# active_flag ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("deakt,expected", [
    ("", "Y"), ("2026-12-08", "N"), ("2026-12-09", "N"), ("2026-12-10", "Y"), ("2001-01-01", "N"),
])
def test_active_flag(deakt, expected):
    assert active_flag(deakt, TODAY) == expected


# 日期欄位 ------------------------------------------------------------------------------------------
DATE_CASES = [
    # (BPM 舊值, SAP 值, 期望寫入；NO = 不寫)
    ("2024-09-11 00:00:00", "20240911", "NO"),
    ("2024-09-11", "20240911", "NO"),                       # 只比前 10 碼
    ("2024-09-11 13:45:00", "20240911", "NO"),
    (" 2024-09-11 00:00:00 ", "20240911", "NO"),
    ("2021-10-01 00:00:00", "20240911", "2024-09-11 00:00:00"),
    ("2024/09/11", "20240911", "2024-09-11 00:00:00"),      # 格式不同 → 統一成 SAP 格式
    (None, "20240911", "2024-09-11 00:00:00"),
    ("", "20240911", "2024-09-11 00:00:00"),
    ("2024-09-11 00:00:00", "", None),                      # SAP 空值 → 清成 NULL
    ("2024-09-11 00:00:00", "00000000", None),
    (None, "", "NO"),
    ("", "00000000", "NO"),
]
NO = "NO"


@pytest.mark.parametrize("col,sap_field", [("Acquisition_Date", "AKTIV"), ("Deactivate_Date", "DEAKT")])
@pytest.mark.parametrize("old,sap_value,want", DATE_CASES)
def test_date_columns(col, sap_field, old, sap_value, want):
    # DEAKT 用未來日期，避免 is_Active 一起變動干擾
    if sap_field == "DEAKT" and sap_value.strip("0"):
        sap_value = "20991231" if want != NO else sap_value
        if want != NO:
            want = "2099-12-31 00:00:00"
        elif old:
            old = "2099-12-31" + old[10:]
            sap_value = "20991231"
    master = master_row(**{col: old})
    result = run([master], [sap_row(**{sap_field: sap_value})])
    targets = result["updates"].get(1, {})
    if want == NO:
        assert col not in targets
        assert not [c for c in result["changes"] if c["Field"] == col]
    else:
        assert targets[col] == want
        change = [c for c in result["changes"] if c["Field"] == col][0]
        assert change["New"] == ("" if want is None else want)
        assert change["Old"] == (old or "").strip()


def test_null_is_written_as_none_not_empty_string():
    result = run([master_row(Acquisition_Date="2024-09-11 00:00:00")], [sap_row(AKTIV="")])
    assert result["updates"][1]["Acquisition_Date"] is None


# is_Active 矩陣 ------------------------------------------------------------------------------------
DEAKTS = [("", "Y"), ("20261208", "N"), ("20261209", "N"), ("20261210", "Y"), ("00000000", "Y")]
OLD_ACTIVE = ["Y", "N", "", None, "y", "n", " N "]


@pytest.mark.parametrize("deakt,flag", DEAKTS)
@pytest.mark.parametrize("old", OLD_ACTIVE)
def test_is_active_matrix(deakt, flag, old):
    deakt_iso = sap_date(deakt) or ""
    master = master_row(is_Active=old, Deactivate_Date=f"{deakt_iso} 00:00:00" if deakt_iso else None)
    result = run([master], [sap_row(DEAKT=deakt)])
    targets = result["updates"].get(1, {})
    changed = (old or "").strip().upper() != flag
    assert ("is_Active" in targets) is changed
    assert len(result["activation_changes"]) == (1 if changed else 0)
    assert result["stats"]["activation_changes"] == (1 if changed else 0)
    if changed:
        assert targets["is_Active"] == flag
        a = result["activation_changes"][0]
        assert (a["Old_Active"], a["New_Active"]) == ((old or "").strip(), flag)
        assert a["Action"] == ("停用" if flag == "N" else "重新啟用")
        assert a["DEAKT"] == deakt_iso
        assert (a["Asset_No"], a["Keeper"], a["Keeper_Name"]) == ("161670000530", "dy_lee", "李丹洋 DY Lee")
    # 日期欄位已一致，不應有其他異動
    assert set(targets) <= {"is_Active"}


def test_deactivation_writes_date_and_flag_together():
    result = run([master_row()], [sap_row(DEAKT="20261117")])
    assert result["updates"][1] == {"Deactivate_Date": "2026-11-17 00:00:00", "is_Active": "N"}


def test_sap_cancels_deactivation_restores_y_and_clears_date():
    master = master_row(is_Active="N", Deactivate_Date="2026-11-17 00:00:00")
    result = run([master], [sap_row(DEAKT="")])
    assert result["updates"][1] == {"Deactivate_Date": None, "is_Active": "Y"}
    assert result["activation_changes"][0]["Action"] == "重新啟用"


def test_future_deakt_records_date_but_stays_active_until_due():
    master = master_row()
    before = run([master], [sap_row(DEAKT="20261231")])
    assert before["updates"][1] == {"Deactivate_Date": "2026-12-31 00:00:00"}
    after = run([master_row(Deactivate_Date="2026-12-31 00:00:00")], [sap_row(DEAKT="20261231")],
                today=date(2026, 12, 31))
    assert after["updates"][1] == {"is_Active": "N"}


def test_activation_sheet_uses_new_keeper_when_keeper_also_changes():
    result = run([master_row()], [sap_row(DEAKT="20261101", KFZKZ="91000001")])
    a = result["activation_changes"][0]
    assert (a["Keeper"], a["Keeper_Name"]) == ("amy_wang", "王小美 Amy Wang")


# 適用範圍 ------------------------------------------------------------------------------------------
STALE = dict(Acquisition_Date="1999-01-01 00:00:00", Deactivate_Date="1999-01-01 00:00:00", is_Active="N")


@pytest.mark.parametrize("reg_type", ["NONASSET", "", None])
def test_non_asset_reg_type_status_untouched(reg_type):
    result = run([master_row(Reg_Type=reg_type, **STALE)], [sap_row()])
    assert not set(result["updates"].get(1, {})) & set(STATUS_COLUMNS)
    assert result["activation_changes"] == []


def test_reg_type_compare_is_case_insensitive():
    result = run([master_row(Reg_Type=" asset ", **STALE)], [sap_row()])
    assert set(result["updates"][1]) == set(STATUS_COLUMNS)


def test_asset_missing_in_sap_status_untouched():
    result = run([master_row(**STALE)], [sap_row(anln1="999")])
    assert result["updates"] == {} and len(result["sap_missing"]) == 1


def test_asset_skipped_in_sap_status_untouched():
    result = run([master_row(**STALE)], [sap_row(TXT50="")])
    assert result["updates"] == {} and len(result["sap_skipped"]) == 1


def test_master_without_asset_no_status_untouched():
    result = run([master_row(asset=None, **STALE)], [sap_row()])
    assert not set(result["updates"].get(1, {})) & set(STATUS_COLUMNS)


def test_other_fields_still_never_overwritten_with_empty():
    result = run([master_row(**STALE)], [sap_row(TXA50="", STORT="", AKTIV="", DEAKT="")])
    t = result["updates"][1]
    assert "Instrument_Spec" not in t and "Location_Code" not in t
    assert t == {"Acquisition_Date": None, "Deactivate_Date": None, "is_Active": "Y"}


# 組合：舊狀態 × SAP 狀態 ----------------------------------------------------------------------------
OLD_STATES = [("2024-09-11 00:00:00", None, "Y"), ("2021-10-01 00:00:00", None, "N"),
              (None, "2026-11-17 00:00:00", "N"), ("2024-09-11 00:00:00", "2026-11-17 00:00:00", "Y")]
SAP_STATES = [("20240911", ""), ("", ""), ("20240911", "20261117"), ("20211001", "20270101"), ("", "00000000")]


@pytest.mark.parametrize("old,new", list(product(OLD_STATES, SAP_STATES)))
def test_status_combinations(old, new):
    acq, deact, active = old
    aktiv, deakt = new
    result = run([master_row(Acquisition_Date=acq, Deactivate_Date=deact, is_Active=active)],
                 [sap_row(AKTIV=aktiv, DEAKT=deakt)])
    t = result["updates"].get(1, {})
    # 期望值：依規格逐條算
    want = {}
    for col, old_v, sap_v in (("Acquisition_Date", acq, aktiv), ("Deactivate_Date", deact, deakt)):
        iso = sap_date(sap_v)
        if (old_v or "")[:10] != (iso or ""):
            want[col] = f"{iso} 00:00:00" if iso else None
    flag = "N" if (sap_date(deakt) or "") and sap_date(deakt) <= "2026-12-09" else "Y"
    if active != flag:
        want["is_Active"] = flag
    assert t == want
    # 寫完後再跑一次，不應再有任何異動（冪等）
    after = master_row(Acquisition_Date=t.get("Acquisition_Date", acq),
                       Deactivate_Date=t.get("Deactivate_Date", deact), is_Active=t.get("is_Active", active))
    assert run([after], [sap_row(AKTIV=aktiv, DEAKT=deakt)])["updates"] == {}


# 報表 ----------------------------------------------------------------------------------------------
def test_report_has_activation_sheet_and_summary_row():
    result = run([master_row(1), master_row(2, asset="161670000531")],
                 [sap_row(DEAKT="20261117"), sap_row(anln1="161670000531", AKTIV="20211001")])
    sheet = {key: (title, cols) for title, key, cols, _ in SHEETS}["activation_changes"]
    assert sheet[0] == "本次停用／重新啟用" and len(sheet[0]) <= 31
    labels = [label for _, label in sheet[1]]
    for want in ("資產編號", "儀器名稱", "保管人帳號", "保管人姓名", "SAP 停用日（DEAKT）",
                 "是否啟用（舊）", "是否啟用（新）", "動作"):
        assert want in labels
    rows = dict(summary_rows(dict(result, run_time="x", mode="DRY_RUN")))
    assert rows["本次停用／重新啟用"] == 1
    assert rows["　欄位異動：取得日期"] == 1
    assert rows["　欄位異動：停用日期"] == 1
    assert rows["　欄位異動：是否啟用"] == 1
