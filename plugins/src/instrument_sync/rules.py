"""
儀器主檔每日 SAP 資料同步 — 合併規則（SRS-20261118-001）

純 Python：不 import airflow / pyodbc / pyrfc，方便單元測試。
每條規則都要有對應測試（plugins/tests/instrument_sync/test_rules.py），修改需經 code review 並先跑 dry-run。
"""
import re
from collections import Counter, defaultdict
from datetime import date

from src.instrument_sync.config import (
    ACTIVE_COLUMN, ALPHA_FIELDS, ASSET_REG_TYPE, DATE_COLUMN_MAP, FIELD_LABELS, FIELD_MAP,
    JUNK_SAP_ACCOUNTS, KEEPER_ROLES, SAP_DATE_FIELDS, SAP_FIELDS, SAP_KEEPER_FIELD, SAP_KEY,
    SAP_REQUIRED_FIELDS, WRITABLE_COLUMNS,
)


class SapValidationError(ValueError):
    """SAP 資料檢核不通過：整次同步中止，主檔不做任何異動"""


# 基本工具 ------------------------------------------------------------------------------------------
def clean(value):
    """None → ''，其餘轉字串並去除前後空白"""
    if value is None:
        return ""
    return str(value).strip()


def alpha_out(value):
    """SAP ALPHA 轉換（輸出）：去掉前導零，全為 0 時保留一個 0"""
    s = clean(value)
    if not s:
        return ""
    return s.lstrip("0") or "0"


_DATE_RE = re.compile(r"^(\d{4})-?(\d{2})-?(\d{2})")


def sap_date(value):
    """
    SAP DATE → 'yyyy-MM-dd'；空值、'00000000' → None
    接受 'YYYYMMDD'、date／datetime 物件、'yyyy-MM-dd…'；其他格式 raise SapValidationError
    """
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    s = clean(value)
    if not s or s.strip("0-") == "":
        return None
    m = _DATE_RE.match(s)
    if m:
        try:
            return date(*map(int, m.groups())).strftime("%Y-%m-%d")
        except ValueError:
            pass
    raise SapValidationError(f"SAP 日期格式錯誤：{s!r}")


def _is_changed(old, new):
    """新值有內容且與舊值不同才算異動（空值不覆蓋）"""
    return bool(new) and clean(old) != new


def _same_account(a, b):
    """BPM 帳號比對不分大小寫（與資料庫定序一致）"""
    return clean(a).casefold() == clean(b).casefold()


# F1/F2 SAP 資料 ------------------------------------------------------------------------------------
def normalize_sap_rows(rows):
    """只保留需要的欄位、去空白、套 ALPHA 轉換"""
    out = []
    for row in rows:
        n = {f: clean(row.get(f)) for f in SAP_FIELDS}
        for f in ALPHA_FIELDS:
            n[f] = alpha_out(n[f])
        for f in SAP_DATE_FIELDS:
            try:
                n[f] = sap_date(row.get(f)) or ""
            except SapValidationError as e:
                raise SapValidationError(f"資產 {n.get(SAP_KEY)} 的 {f}：{e}")
        out.append(n)
    return out


def check_sap_columns(raw_rows):
    """
    RFC 回傳的欄位要包含 AKTIV、DEAKT（RFC 尚未更新時缺少）
    缺少就中止：否則會把所有取得日期清空、所有儀器改回啟用
    """
    if not raw_rows:
        return
    missing = [f for f in SAP_DATE_FIELDS if f not in raw_rows[0]]
    if missing:
        raise SapValidationError(f"SAP 回傳缺少欄位 {', '.join(missing)}（RFC 是否已更新？）")


def validate_sap_rows(rows):
    """檢核不通過即 raise SapValidationError（不重試、不寫入）"""
    if not rows:
        raise SapValidationError("SAP 回傳 0 筆資產資料")

    empty_keys = sum(1 for r in rows if not r.get(SAP_KEY))
    if empty_keys:
        raise SapValidationError(f"SAP 資料有 {empty_keys} 筆資產編號（{SAP_KEY}）為空")

    dup = sorted(k for k, c in Counter(r[SAP_KEY] for r in rows).items() if c > 1)
    if dup:
        raise SapValidationError(f"SAP 資料有 {len(dup)} 個重複資產編號：{', '.join(dup[:20])}")


def split_sap_rows(rows):
    """
    分成可同步與略過（必要欄位空值）兩組
    回傳 (usable: {asset_no: row}, skipped: {asset_no: [缺少的欄位]})
    """
    usable, skipped = {}, {}
    for r in rows:
        missing = [f for f in SAP_REQUIRED_FIELDS if not r.get(f)]
        if missing:
            skipped[r[SAP_KEY]] = missing
        else:
            usable[r[SAP_KEY]] = r
    return usable, skipped


# F4 人事資料 ---------------------------------------------------------------------------------------
def clean_sap_account(value):
    s = clean(value)
    return "" if s.casefold() in JUNK_SAP_ACCOUNTS else s


def is_resigned(member):
    # 只看 Disabled；BPMSysUsers.DateResigned 全部是預設值 1900-01-01，不能用來判斷
    return bool(member.get("Disabled"))


class MemberIndex:
    """BPMSysUsers 的查詢索引：by BPM 帳號（不分大小寫）、by SAP 帳號"""

    def __init__(self, members):
        self.by_account = {}
        self.by_sap = defaultdict(list)
        for m in members:
            account = clean(m.get("Account"))
            if not account:
                continue
            mm = {
                "Account": account,
                "DisplayName": clean(m.get("DisplayName")),
                "SAP_Account": clean_sap_account(m.get("SAP_Account")),
                "resigned": is_resigned(m),
            }
            self.by_account[account.casefold()] = mm
            if mm["SAP_Account"]:
                self.by_sap[mm["SAP_Account"]].append(mm)

    def lookup_account(self, account):
        """回傳 (member, None) 或 (None, 原因)"""
        m = self.by_account.get(clean(account).casefold())
        if m is None:
            return None, "人事資料查無此帳號"
        if m["resigned"]:
            return None, "已離職／帳號停用"
        return m, None

    def lookup_sap_account(self, sap_account):
        """回傳 (member, None) 或 (None, 原因)；同一 SAP 帳號只取在職者，在職者多於一人視為無法判斷"""
        candidates = self.by_sap.get(clean(sap_account), [])
        active = [m for m in candidates if not m["resigned"]]
        if len(active) == 1:
            return active[0], None
        if len(active) > 1:
            return None, "SAP 帳號對到多個 BPM 帳號（{}）".format(", ".join(m["Account"] for m in active))
        if candidates:
            return None, "已離職／帳號停用"
        return None, "人事資料查無此 SAP 帳號"


def build_member_index(members):
    return MemberIndex(members)


# F3 差異比對 ---------------------------------------------------------------------------------------
def _sap_datetime(d):
    """'yyyy-MM-dd' → 主檔格式 'yyyy-MM-dd 00:00:00'；空值 → None（寫入 NULL）"""
    return f"{d} 00:00:00" if d else None


def active_flag(deakt, today):
    """DEAKT 有值且 ≤ 執行日 → 'N'；其他（含 SAP 取消停用）→ 'Y'"""
    return "N" if deakt and deakt <= today.strftime("%Y-%m-%d") else "Y"


def diff_status_fields(master, sap, today):
    """
    取得日期／停用日期／是否啟用：以 SAP 為準，SAP 空值也寫回（NULL／'Y'）
    日期只比前 10 碼，值相同不寫，避免產生沒有意義的 log
    """
    targets = {}
    for sap_field, col in DATE_COLUMN_MAP.items():
        new_date = sap.get(sap_field, "")
        if clean(master.get(col))[:10] != new_date:
            targets[col] = _sap_datetime(new_date)
    flag = active_flag(sap.get("DEAKT", ""), today)
    if clean(master.get(ACTIVE_COLUMN)).upper() != flag:
        targets[ACTIVE_COLUMN] = flag
    return targets



def diff_asset_fields(master, sap):
    """SAP 負責欄位：回傳 {主檔欄位: 新值}，只含真正有變動的欄位"""
    targets = {}
    for sap_field, col in FIELD_MAP.items():
        new = sap.get(sap_field, "")
        if _is_changed(master.get(col), new):
            targets[col] = new
    return targets


def _refresh_by_account(master, role, index):
    """F4：以 BPM 帳號刷新姓名與 SAP 帳號（不換帳號）。回傳 (targets, anomaly_reason)"""
    account = clean(master.get(role.account_col))
    if not account:
        return {}, ("未設定保管人" if role.from_sap else None)
    member, reason = index.lookup_account(account)
    if member is None:
        return {}, reason
    targets = {}
    if _is_changed(master.get(role.name_col), member["DisplayName"]):
        targets[role.name_col] = member["DisplayName"]
    if _is_changed(master.get(role.sap_col), member["SAP_Account"]):
        targets[role.sap_col] = member["SAP_Account"]
    return targets, None


def diff_keepers(master, sap, index):
    """
    保管人相關欄位
    回傳 (targets: {欄位: 新值}, keeper_change: dict | None, anomalies: [dict])
    """
    targets, anomalies, keeper_change = {}, [], None

    for role in KEEPER_ROLES:
        sap_keeper = sap.get(SAP_KEEPER_FIELD, "") if (sap and role.from_sap) else ""

        if sap_keeper:
            # SAP 為準：KFZKZ → BPMSysUsers.SAP_Account → 換保管人三欄
            member, reason = index.lookup_sap_account(sap_keeper)
            if member is None:
                anomalies.append({"Role": role.label, "Value": sap_keeper,
                                  "Reason": f"SAP 保管人 {sap_keeper}：{reason}"})
                continue
            old_account = clean(master.get(role.account_col))
            if not _same_account(old_account, member["Account"]):
                targets[role.account_col] = member["Account"]
                keeper_change = {
                    "Old_Keeper": old_account,
                    "Old_Keeper_Name": clean(master.get(role.name_col)),
                    "New_Keeper": member["Account"],
                    "New_Keeper_Name": member["DisplayName"],
                    "SAP_Keeper": sap_keeper,
                }
            if _is_changed(master.get(role.name_col), member["DisplayName"]):
                targets[role.name_col] = member["DisplayName"]
            if _is_changed(master.get(role.sap_col), member["SAP_Account"]):
                targets[role.sap_col] = member["SAP_Account"]
        else:
            role_targets, reason = _refresh_by_account(master, role, index)
            targets.update(role_targets)
            if reason:
                anomalies.append({"Role": role.label, "Value": clean(master.get(role.account_col)),
                                  "Reason": reason})

    return targets, keeper_change, anomalies


def _display(value):
    return "" if value is None else value


def compute_sync(master_rows, sap_rows, members, today):
    """
    主流程：比對主檔、SAP、人事資料，產生寫入內容與報表
    master_rows: 主檔（MASTER_READ_COLUMNS）；sap_rows: 已 normalize + validate 的 SAP 資料；members: BPMSysUsers
    today: 執行日（date，台北時間），判斷 DEAKT 是否已生效
    回傳 dict：
      updates  {Instrument_No: {欄位: 新值}}  — 只含有異動的儀器與欄位
      synced   [Instrument_No]                 — 在 SAP 比對成功、要更新 Last_Sync_Date 的儀器
      changes / sap_missing / sap_skipped / keeper_changes / keeper_anomalies / activation_changes — 報表區塊
      stats                                    — 執行摘要
    """
    usable, skipped = split_sap_rows(sap_rows)
    index = build_member_index(members)

    updates, synced = {}, []
    changes, sap_missing, sap_skipped, keeper_changes, keeper_anomalies = [], [], [], [], []
    activation_changes = []
    master_with_asset = 0

    for m in master_rows:
        no = m["Instrument_No"]
        asset = clean(m.get("Asset_No"))
        base = {"Instrument_No": no, "Asset_No": asset, "Instrument_Name": clean(m.get("Instrument_Name"))}

        sap = None
        if asset:
            master_with_asset += 1
            if asset in usable:
                sap = usable[asset]
                synced.append(no)
            elif asset in skipped:
                sap_skipped.append(dict(base, Reason="SAP 必要欄位空值：" + ", ".join(skipped[asset])))
            else:
                sap_missing.append(dict(base, Reason="SAP 查無此資產（可能已報廢或資產編號錯誤）"))

        targets = diff_asset_fields(m, sap) if sap else {}
        if sap and clean(m.get("Reg_Type")).upper() == ASSET_REG_TYPE:
            targets.update(diff_status_fields(m, sap, today))
        k_targets, k_change, k_anomalies = diff_keepers(m, sap, index)
        targets.update(k_targets)

        if k_change:
            keeper_changes.append(dict(base, **k_change))
        for a in k_anomalies:
            keeper_anomalies.append(dict(base, **a))

        bad = set(targets) - WRITABLE_COLUMNS
        if bad:  # 防呆：規則寫錯也不可能寫到白名單以外的欄位
            raise RuntimeError(f"規則產生白名單以外的欄位：{sorted(bad)}")

        if targets:
            updates[no] = targets
            for col, new in targets.items():
                changes.append(dict(base, Field=col, Field_Label=FIELD_LABELS.get(col, col),
                                    Old=clean(m.get(col)), New=_display(new)))

        if ACTIVE_COLUMN in targets:
            new_flag = targets[ACTIVE_COLUMN]
            activation_changes.append(dict(
                base,
                Keeper=targets.get("Keeper", clean(m.get("Keeper"))),
                Keeper_Name=targets.get("Keeper_Name", clean(m.get("Keeper_Name"))),
                DEAKT=sap.get("DEAKT", ""),
                Old_Active=clean(m.get(ACTIVE_COLUMN)),
                New_Active=new_flag,
                Action="停用" if new_flag == "N" else "重新啟用",
            ))

    stats = {
        "sap_rows": len(sap_rows),
        "master_rows": len(master_rows),
        "master_with_asset": master_with_asset,
        "matched": len(synced),
        "changed_instruments": len(updates),
        "change_count": len(changes),
        "field_counts": dict(Counter(c["Field"] for c in changes)),
        "sap_missing": len(sap_missing),
        "sap_skipped": len(sap_skipped),
        "keeper_changes": len(keeper_changes),
        "keeper_anomalies": len(keeper_anomalies),
        "activation_changes": len(activation_changes),
    }
    return {
        "updates": updates,
        "synced": synced,
        "changes": changes,
        "sap_missing": sap_missing,
        "sap_skipped": sap_skipped,
        "keeper_changes": keeper_changes,
        "keeper_anomalies": keeper_anomalies,
        "activation_changes": activation_changes,
        "stats": stats,
    }
