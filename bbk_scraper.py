"""BBK Kodu Çıkarma Aracı — DASK Adres Kodu Sorgulama"""

import tkinter as tk
from tkinter import ttk, filedialog, messagebox
import requests
from bs4 import BeautifulSoup
import pandas as pd
import difflib
import threading
import re
import json
import os
import time
from datetime import datetime

try:
    import tksvg
    HAS_TKSVG = True
except ImportError:
    HAS_TKSVG = False

# --- Constants ---

BASE_URL = "https://adreskodu.dask.gov.tr"
API_URL = f"{BASE_URL}/site-element/control/load.ashx"
TIMEOUT = 15

LOGO_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logo.svg")

COLORS = {
    "bg": "#f5f7fa",
    "panel": "#ffffff",
    "accent": "#A9C338",
    "text": "#152f4c",
    "text_dim": "#6b7280",
    "success": "#7bbd22",
    "error": "#e63946",
    "info": "#6b7280",
    "input_border": "#d1d5db",
    "result_bg": "#f0f7e6",
    "result_border": "#8CA42D",
    "yellow": "#FFCB05",
}

IL_MAP = {
    "ADANA": 1, "ADIYAMAN": 2, "AFYONKARAHİSAR": 3, "AĞRI": 4,
    "AKSARAY": 68, "AMASYA": 5, "ANKARA": 6, "ANTALYA": 7,
    "ARDAHAN": 75, "ARTVİN": 8, "AYDIN": 9, "BALIKESİR": 10,
    "BARTIN": 74, "BATMAN": 72, "BAYBURT": 69, "BİLECİK": 11,
    "BİNGÖL": 12, "BİTLİS": 13, "BOLU": 14, "BURDUR": 15,
    "BURSA": 16, "ÇANAKKALE": 17, "ÇANKIRI": 18, "ÇORUM": 19,
    "DENİZLİ": 20, "DİYARBAKIR": 21, "DÜZCE": 81, "EDİRNE": 22,
    "ELAZIĞ": 23, "ERZİNCAN": 24, "ERZURUM": 25, "ESKİŞEHİR": 26,
    "GAZİANTEP": 27, "GİRESUN": 28, "GÜMÜŞHANE": 29, "HAKKARİ": 30,
    "HATAY": 31, "IĞDIR": 76, "ISPARTA": 32, "İSTANBUL": 34,
    "İZMİR": 35, "KAHRAMANMARAŞ": 46, "KARABÜK": 78, "KARAMAN": 70,
    "KARS": 36, "KASTAMONU": 37, "KAYSERİ": 38, "KIRIKKALE": 71,
    "KIRKLARELİ": 39, "KIRŞEHİR": 40, "KİLİS": 79, "KOCAELİ": 41,
    "KONYA": 42, "KÜTAHYA": 43, "MALATYA": 44, "MANİSA": 45,
    "MARDİN": 47, "MERSİN": 33, "MUĞLA": 48, "MUŞ": 49,
    "NEVŞEHİR": 50, "NİĞDE": 51, "ORDU": 52, "OSMANİYE": 80,
    "RİZE": 53, "SAKARYA": 54, "SAMSUN": 55, "SİİRT": 56,
    "SİNOP": 57, "SİVAS": 58, "ŞANLIURFA": 63, "ŞIRNAK": 73,
    "TEKİRDAĞ": 59, "TOKAT": 60, "TRABZON": 61, "TUNCELİ": 62,
    "UŞAK": 64, "VAN": 65, "YALOVA": 77, "YOZGAT": 66, "ZONGULDAK": 67,
}

IL_NAMES = sorted(IL_MAP.keys(), key=lambda x: x.replace("İ", "I").replace("Ş", "S").replace("Ç", "C").replace("Ğ", "G").replace("Ü", "U").replace("Ö", "O"))

# --- FuzzyMatcher ---

class FuzzyMatcher:
    """Turkish text normalization and fuzzy string matching."""

    SUFFIXES = [
        "MAHALLESİ", "MAHALLESI", "MAH.", "MAH",
        "CADDESİ", "CADDESI", "CAD.", "CAD",
        "SOKAĞI", "SOKAGI", "SOK.", "SOK",
        "BULVARI", "BLV.", "BLV",
    ]

    @staticmethod
    def normalize(text: str) -> str:
        if not text:
            return ""
        t = text.upper()
        # Turkish char normalization
        t = t.replace("İ", "I").replace("I", "I")
        t = t.replace("Ş", "S").replace("Ç", "C").replace("Ğ", "G")
        t = t.replace("Ö", "O").replace("Ü", "U")
        # Remove parenthesized type labels: (CADDE), (SOKAK), (BULVAR), (MEYDAN)
        t = re.sub(r"\s*\([^)]*\)\s*", " ", t)
        # Remove known suffixes
        for suffix in FuzzyMatcher.SUFFIXES:
            norm_suffix = suffix.replace("İ", "I").replace("Ş", "S").replace("Ç", "C").replace("Ğ", "G").replace("Ö", "O").replace("Ü", "U")
            if t.endswith(norm_suffix):
                t = t[: -len(norm_suffix)]
                break
        t = re.sub(r"\s+", " ", t).strip()
        return t

    @staticmethod
    def best_match(query: str, candidates: list[dict], threshold: float = 0.80) -> dict | None:
        if not query or not candidates:
            return None
        norm_query = FuzzyMatcher.normalize(query)
        best_score = 0.0
        best_candidate = None
        for c in candidates:
            norm_text = FuzzyMatcher.normalize(c["text"])
            score = difflib.SequenceMatcher(None, norm_query, norm_text).ratio()
            if score > best_score:
                best_score = score
                best_candidate = c
        if best_score >= threshold:
            return best_candidate
        return None

# --- DaskClient ---

class DaskClient:
    """Handles HTTP session and DASK API communication."""

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "X-Requested-With": "XMLHttpRequest",
        })
        self.viewstate = ""
        self.viewstate_generator = ""
        self.connected = False

    def connect(self) -> bool:
        try:
            resp = self.session.get(BASE_URL, timeout=TIMEOUT)
            resp.raise_for_status()
            soup = BeautifulSoup(resp.text, "html.parser")
            vs = soup.find("input", {"name": "__VIEWSTATE"})
            vsg = soup.find("input", {"name": "__VIEWSTATEGENERATOR"})
            if vs and vsg:
                self.viewstate = vs.get("value", "")
                self.viewstate_generator = vsg.get("value", "")
                self.connected = True
                return True
            return False
        except requests.RequestException:
            self.connected = False
            return False

    def _post_raw(self, data: dict, retry: bool = True) -> str:
        """Send POST and return raw response text."""
        payload = {
            "__VIEWSTATE": self.viewstate,
            "__VIEWSTATEGENERATOR": self.viewstate_generator,
        }
        payload.update(data)
        try:
            resp = self.session.post(API_URL, data=payload, timeout=TIMEOUT)
            resp.raise_for_status()
            return resp.text
        except requests.RequestException:
            if retry and self.connect():
                return self._post_raw(data, retry=False)
            return ""

    def _post_json(self, t: str, u) -> list[dict]:
        """POST and parse JSON response (for ilce, vilayet, mahalle)."""
        text = self._post_raw({"t": t, "u": u})
        if not text:
            return []
        try:
            result = json.loads(text)
            items = result.get("yt", [])
            # Filter out "SEÇİNİZ" placeholder entries
            return [i for i in items if i.get("value")]
        except json.JSONDecodeError:
            return []

    def _post_html_table(self, t: str, u) -> list[dict]:
        """POST and parse HTML table response (for cadde, bina)."""
        text = self._post_raw({"t": t, "u": u})
        if not text:
            return []
        soup = BeautifulSoup(text, "html.parser")
        results = []
        for row in soup.find_all("tr", id=True):
            rid = row.get("id", "")
            tds = row.find_all("td")
            if t == "sf" and len(tds) >= 2:
                # Cadde: id="s{id}", cells=[type, name, ...]
                cadde_id = rid.lstrip("s")
                cadde_name = tds[1].get_text(strip=True)
                cadde_type = tds[0].get_text(strip=True)
                display = f"{cadde_name} ({cadde_type})" if cadde_type else cadde_name
                results.append({"value": cadde_id, "text": display})
            elif t == "dk" and len(tds) >= 2:
                # Bina: id="d{id}", cells=[bina_no, bbk_kodu, site, apartman, ...]
                bina_no = tds[0].get_text(strip=True)
                bbk_kodu = tds[1].get_text(strip=True) if len(tds) > 1 else ""
                results.append({"value": bbk_kodu, "text": bina_no})
            elif t == "ick":
                # Ic kapi: id="i{id}", cells=[kapi_no, select_link]
                # Address code is in the onclick: showKodWithParam('CODE')
                kapi_no = tds[0].get_text(strip=True) if tds else ""
                a_tag = row.find("a")
                onclick = a_tag.get("onclick", "") if a_tag else ""
                m = re.search(r"showKodWithParam\('(\d+)'\)", onclick)
                adres_kodu = m.group(1) if m else ""
                display = kapi_no if kapi_no else "(boş)"
                results.append({"value": adres_kodu, "text": display})
        return results

    def get_ilce_list(self, il_id: int) -> list[dict]:
        return self._post_json("ce", il_id)

    def get_vilayet_list(self, ilce_id: int) -> list[dict]:
        return self._post_json("vl", ilce_id)

    def get_mahalle_list(self, vilayet_id: int) -> list[dict]:
        return self._post_json("mh", vilayet_id)

    def get_cadde_list(self, mahalle_id: int) -> list[dict]:
        return self._post_html_table("sf", mahalle_id)

    def get_bina_list(self, cadde_id: int) -> list[dict]:
        return self._post_html_table("dk", cadde_id)

    def get_ickapi_list(self, bbk_kodu) -> list[dict]:
        """Get ic kapi (unit/apartment) list for a building."""
        return self._post_html_table("ick", bbk_kodu)

# --- CoordinateResolver ---

class CoordinateResolver:
    """Reverse geocoding via Nominatim (OpenStreetMap)."""

    NOMINATIM_URL = "https://nominatim.openstreetmap.org/reverse"

    @staticmethod
    def validate_coords(lat: str, lon: str) -> tuple[float, float] | None:
        try:
            lat_f = float(lat.strip().replace(",", "."))
            lon_f = float(lon.strip().replace(",", "."))
            if -90 <= lat_f <= 90 and -180 <= lon_f <= 180:
                return (lat_f, lon_f)
            return None
        except (ValueError, AttributeError):
            return None

    @staticmethod
    def reverse_geocode(lat: float, lon: float) -> dict:
        result = {"il": "", "ilce": "", "mahalle": "", "cadde": ""}
        try:
            resp = requests.get(
                CoordinateResolver.NOMINATIM_URL,
                params={"lat": lat, "lon": lon, "format": "json", "accept-language": "tr", "addressdetails": 1},
                headers={"User-Agent": "BBKScraper/1.0"},
                timeout=TIMEOUT,
            )
            resp.raise_for_status()
            data = resp.json()
            addr = data.get("address", {})
            result["il"] = addr.get("state", addr.get("province", ""))
            result["ilce"] = addr.get("county", addr.get("town", addr.get("city", "")))
            result["mahalle"] = addr.get("suburb", addr.get("neighbourhood", addr.get("quarter", "")))
            result["cadde"] = addr.get("road", "")
        except (requests.RequestException, json.JSONDecodeError):
            pass
        return result

    NOMINATIM_SEARCH_URL = "https://nominatim.openstreetmap.org/search"

    @staticmethod
    def forward_geocode(il: str, ilce: str, mahalle: str, cadde: str, bina: str = "") -> tuple[str, str]:
        """Forward geocode an address to lat/lon. Returns (lat, lon) as strings, or ("", "")."""
        query_parts = [p for p in [cadde, mahalle, ilce, il] if p]
        if bina:
            query_parts.insert(0, bina)
        query = ", ".join(query_parts)
        if not query:
            return ("", "")
        try:
            resp = requests.get(
                CoordinateResolver.NOMINATIM_SEARCH_URL,
                params={"q": query, "format": "json", "limit": 1, "accept-language": "tr"},
                headers={"User-Agent": "BBKScraper/1.0"},
                timeout=TIMEOUT,
            )
            resp.raise_for_status()
            data = resp.json()
            if data:
                return (data[0].get("lat", ""), data[0].get("lon", ""))
        except (requests.RequestException, json.JSONDecodeError):
            pass
        return ("", "")

# --- BatchProcessor ---

class AddressParser:
    """Parse Google Maps style Turkish addresses into components."""

    @staticmethod
    def parse(address: str) -> dict:
        """Parse address like 'Telsizler, Beşik Sk. No:41 D:3, 34410 Kağıthane/İstanbul'

        Returns:
            Dict with il, ilce, mahalle, cadde, bina keys.
        """
        result = {"il": "", "ilce": "", "mahalle": "", "cadde": "", "bina": ""}
        if not address or not isinstance(address, str):
            return result

        addr = address.strip()

        # Extract bina no: "No:41" or "No: 41" or "No.41" (just the number, not D:X)
        bina_match = re.search(r'No[.:]\s*(\d+(?:\s*[A-Za-z])?)', addr, re.IGNORECASE)
        if bina_match:
            result["bina"] = bina_match.group(1).strip()
            # Don't capture "D:3" part as bina
            result["bina"] = re.sub(r'\s*D$', '', result["bina"]).strip()

        # Split by comma
        parts = [p.strip() for p in addr.split(",") if p.strip()]

        if len(parts) >= 3:
            # Format: Mahalle, Cadde No:X D:X, PostaKodu İlçe/İl
            result["mahalle"] = re.sub(r'\s+(Mah\.?|Mahallesi)\s*$', '', parts[0], flags=re.IGNORECASE).strip()

            # Cadde from second part (remove No:X, D:X etc.)
            cadde_raw = parts[1]
            # Remove No:X D:X Kat:X patterns (order matters)
            cadde_raw = re.sub(r'\s*No[.:]\s*\d+[A-Za-z]?\s*(?:D[.:]\s*\d+)?', '', cadde_raw, flags=re.IGNORECASE)
            cadde_raw = re.sub(r'\s*\bD[.:]\s*\d+', '', cadde_raw, flags=re.IGNORECASE)
            cadde_raw = re.sub(r'\s*\bKat[.:]\s*\d+', '', cadde_raw, flags=re.IGNORECASE)
            cadde_raw = re.sub(r'[.:]+\s*$', '', cadde_raw)  # trailing punctuation
            result["cadde"] = cadde_raw.strip()

            # Last part: "34410 Kağıthane/İstanbul" or "Kağıthane/İstanbul"
            last = parts[-1]
            # Remove postal code
            last = re.sub(r'^\d{5}\s*', '', last).strip()
            # Split by /
            if "/" in last:
                ilce_il = last.split("/")
                result["ilce"] = ilce_il[0].strip()
                result["il"] = ilce_il[-1].strip()
            else:
                result["ilce"] = last

        elif len(parts) == 2:
            # Simpler: "Cadde No:X, İlçe/İl"
            cadde_raw = parts[0]
            cadde_raw = re.sub(r'\s*No[.:]\s*\d+\s*[A-Za-z]?', '', cadde_raw, flags=re.IGNORECASE)
            result["cadde"] = cadde_raw.strip()
            last = parts[-1]
            last = re.sub(r'^\d{5}\s*', '', last).strip()
            if "/" in last:
                ilce_il = last.split("/")
                result["ilce"] = ilce_il[0].strip()
                result["il"] = ilce_il[-1].strip()

        return result


class BatchProcessor:
    """Excel/CSV batch processing for BBK lookups."""

    REQUIRED_COLUMNS = {"il", "ilce", "mahalle", "cadde", "bina"}

    @staticmethod
    def load_file(path: str) -> pd.DataFrame:
        ext = os.path.splitext(path)[1].lower()
        if ext in (".xlsx", ".xls"):
            df = pd.read_excel(path)
        elif ext == ".csv":
            df = pd.read_csv(path)
        else:
            raise ValueError(f"Desteklenmeyen dosya formati: {ext}")
        df.columns = [c.strip().lower() for c in df.columns]

        # If single "adres" column exists, parse it into components
        if "adres" in df.columns:
            parsed = df["adres"].apply(lambda x: AddressParser.parse(str(x)))
            for col in ["il", "ilce", "mahalle", "cadde", "bina"]:
                if col not in df.columns:
                    df[col] = parsed.apply(lambda x: x[col])
                # Fill empty cells from parsed address
                mask = df[col].isna() | (df[col].astype(str).str.strip() == "")
                df.loc[mask, col] = parsed[mask].apply(lambda x: x[col])

        missing = BatchProcessor.REQUIRED_COLUMNS - set(df.columns)
        if missing:
            raise ValueError(f"Eksik sutunlar: {', '.join(sorted(missing))} — ya da tek 'adres' sutunu kullanin")
        return df

    @staticmethod
    def process_row(row: pd.Series, client: DaskClient, matcher: FuzzyMatcher) -> dict:
        result = {"bbk_kodu": "", "durum": ""}
        il_name = str(row["il"]).strip().upper()
        il_id = None
        for map_name, map_id in IL_MAP.items():
            if FuzzyMatcher.normalize(il_name) == FuzzyMatcher.normalize(map_name):
                il_id = map_id
                break
        if il_id is None:
            result["durum"] = f"HATA: Il bulunamadi — '{row['il']}'"
            return result

        ilce_list = client.get_ilce_list(il_id)
        if not ilce_list:
            result["durum"] = "HATA: Ilce listesi alinamadi"
            return result
        ilce_match = matcher.best_match(str(row["ilce"]), ilce_list)
        if not ilce_match:
            result["durum"] = f"HATA: Ilce bulunamadi — '{row['ilce']}'"
            return result

        vilayet_list = client.get_vilayet_list(int(ilce_match["value"]))
        if not vilayet_list:
            result["durum"] = "HATA: Koy/Bucak listesi alinamadi"
            return result
        vilayet_id = vilayet_list[0]["value"]

        mahalle_list = client.get_mahalle_list(int(vilayet_id))
        if not mahalle_list:
            result["durum"] = "HATA: Mahalle listesi alinamadi"
            return result
        mahalle_match = matcher.best_match(str(row["mahalle"]), mahalle_list)
        if not mahalle_match:
            result["durum"] = f"HATA: Mahalle bulunamadi — '{row['mahalle']}'"
            return result

        cadde_list = client.get_cadde_list(int(mahalle_match["value"]))
        if not cadde_list:
            result["durum"] = "HATA: Cadde listesi alinamadi"
            return result
        cadde_match = matcher.best_match(str(row["cadde"]), cadde_list)
        if not cadde_match:
            result["durum"] = f"HATA: Cadde bulunamadi — '{row['cadde']}'"
            return result

        bina_list = client.get_bina_list(int(cadde_match["value"]))
        if not bina_list:
            result["durum"] = "HATA: Bina listesi alinamadi"
            return result
        bina_str = str(row["bina"]).strip()
        bina_match = None
        for b in bina_list:
            if b["text"].strip() == bina_str:
                bina_match = b
                break
        if not bina_match:
            bina_match = matcher.best_match(bina_str, bina_list, threshold=0.90)
        if not bina_match:
            result["durum"] = f"HATA: Bina bulunamadi — '{row['bina']}'"
            return result

        # Get ic kapi list and pick first (or only) unit
        bbk_kodu = bina_match["value"]
        ickapi_list = client.get_ickapi_list(bbk_kodu)
        if ickapi_list:
            adres_kodu = ickapi_list[0]["value"]
            if adres_kodu:
                result["bbk_kodu"] = adres_kodu
                result["durum"] = "Basarili"
            else:
                result["bbk_kodu"] = bbk_kodu
                result["durum"] = "Basarili (bina kodu)"
        else:
            result["bbk_kodu"] = bbk_kodu
            result["durum"] = "Basarili (bina kodu)"
        return result

    @staticmethod
    def save_results(df: pd.DataFrame, original_path: str) -> str:
        base = os.path.splitext(original_path)[0]
        output_path = f"{base}_BBK.xlsx"
        df.to_excel(output_path, index=False)
        return output_path


# --- BBKApp GUI ---

class BBKApp(tk.Tk):
    """Main application window."""

    def __init__(self):
        super().__init__()
        self.title("BBK Kodu Çıkarma Aracı — DASK")
        self.geometry("980x720")
        self.minsize(980, 720)
        self.configure(bg=COLORS["bg"])

        self.client = DaskClient()
        self.matcher = FuzzyMatcher()
        self.batch_stop_event = threading.Event()
        self._dropdown_data = {}
        self._autofill_target = None  # Set by coord copy: {"ilce": "...", "mahalle": "...", "cadde": "..."}

        self._setup_styles()
        self._build_connection_bar()
        self._build_results_panel()
        self._build_notebook()
        self._set_ui_state(connected=False)

    # --- Styles ---

    def _setup_styles(self):
        style = ttk.Style(self)
        style.theme_use("clam")
        style.configure(".", background=COLORS["bg"], foreground=COLORS["text"],
                         fieldbackground=COLORS["panel"], font=("Segoe UI", 10))
        style.configure("TFrame", background=COLORS["bg"])
        style.configure("TLabel", background=COLORS["bg"], foreground=COLORS["text"])
        style.configure("TLabelframe", background=COLORS["bg"], foreground=COLORS["text"])
        style.configure("TLabelframe.Label", background=COLORS["bg"], foreground=COLORS["text"])
        style.configure("TNotebook", background=COLORS["bg"], borderwidth=0, tabmargins=[0, 0, 0, 0])
        style.configure("TNotebook.Tab", background=COLORS["panel"],
                         foreground=COLORS["text_dim"], padding=[20, 8])
        style.map("TNotebook.Tab",
                   background=[("selected", COLORS["bg"])],
                   foreground=[("selected", COLORS["accent"])])
        style.layout("TNotebook", [("TNotebook.client", {"sticky": "nswe"})])
        style.layout("TNotebook.Tab", [
            ("Notebook.tab", {"sticky": "nswe", "children": [
                ("Notebook.padding", {"side": "top", "sticky": "nswe", "children": [
                    ("Notebook.label", {"side": "top", "sticky": ""})
                ]})
            ]})
        ])
        style.configure("TCombobox", fieldbackground=COLORS["panel"],
                         background=COLORS["panel"], foreground=COLORS["text"],
                         selectbackground=COLORS["accent"], selectforeground=COLORS["text"],
                         arrowcolor=COLORS["text"])
        style.map("TCombobox",
                   fieldbackground=[("readonly", COLORS["panel"]), ("disabled", COLORS["bg"])],
                   foreground=[("readonly", COLORS["text"]), ("disabled", COLORS["text_dim"])],
                   selectbackground=[("readonly", COLORS["panel"])],
                   selectforeground=[("readonly", COLORS["text"])])
        # Fix dropdown listbox colors (the popup)
        self.option_add("*TCombobox*Listbox.background", COLORS["panel"])
        self.option_add("*TCombobox*Listbox.foreground", COLORS["text"])
        self.option_add("*TCombobox*Listbox.selectBackground", COLORS["accent"])
        self.option_add("*TCombobox*Listbox.selectForeground", COLORS["text"])
        style.configure("Accent.TButton", background=COLORS["accent"],
                         foreground="#ffffff", font=("Segoe UI", 10, "bold"))
        style.map("Accent.TButton", background=[("active", "#8CA42D")])
        style.configure("Success.TButton", background="#8CA42D", foreground="#ffffff")
        style.configure("TProgressbar", background=COLORS["accent"],
                         troughcolor=COLORS["panel"])
        style.configure("Treeview", background=COLORS["panel"],
                         foreground=COLORS["text"], fieldbackground=COLORS["panel"],
                         rowheight=24, font=("Segoe UI", 9))
        style.configure("Treeview.Heading", background=COLORS["bg"],
                         foreground=COLORS["text_dim"], font=("Segoe UI", 9, "bold"))
        style.map("Treeview", background=[("selected", COLORS["accent"])])

    # --- Connection Bar ---

    def _build_connection_bar(self):
        hdr_bg = "#ffffff"
        bar = tk.Frame(self, bg=hdr_bg, padx=16, pady=8)
        bar.pack(fill="x", side="top")
        left = tk.Frame(bar, bg=hdr_bg)
        left.pack(side="left")
        # Logo
        self._logo_image = None
        if HAS_TKSVG and os.path.isfile(LOGO_PATH):
            try:
                self._logo_image = tksvg.SvgImage(file=LOGO_PATH, scaletowidth=160)
                tk.Label(left, image=self._logo_image, bg=hdr_bg).pack(side="left", padx=(0, 12))
            except Exception:
                self._logo_image = None
        if self._logo_image is None:
            tk.Label(left, text="FONIVA", bg=hdr_bg,
                     fg=COLORS["accent"], font=("Segoe UI", 16, "bold")).pack(side="left", padx=(0, 12))
        tk.Label(left, text="BBK Kodu Çıkarma Aracı", bg=hdr_bg,
                 fg="#152f4c", font=("Segoe UI", 11, "bold")).pack(side="left")
        tk.Label(left, text="  DASK Adres Kodu", bg=hdr_bg,
                 fg=COLORS["text_dim"], font=("Segoe UI", 9)).pack(side="left")
        right = tk.Frame(bar, bg=hdr_bg)
        right.pack(side="right")
        self.status_label = tk.Label(right, text="● Bağlı Değil", bg=hdr_bg,
                                      fg=COLORS["error"], font=("Segoe UI", 10))
        self.status_label.pack(side="left", padx=(0, 12))
        self.connect_btn = tk.Button(right, text="Bağlan", bg=COLORS["accent"],
                                      fg="#ffffff", font=("Segoe UI", 10, "bold"),
                                      bd=0, padx=16, pady=4, cursor="hand2",
                                      activebackground="#8CA42D", activeforeground="#ffffff",
                                      command=self._on_connect)
        self.connect_btn.pack(side="left")
        tk.Frame(self, bg=COLORS["yellow"], height=2).pack(fill="x", side="top")

    def _set_ui_state(self, connected: bool):
        state = "normal" if connected else "disabled"
        if hasattr(self, "notebook"):
            for tab_id in self.notebook.tabs():
                self.notebook.tab(tab_id, state=state)
        if connected:
            self.status_label.config(text="● Bağlı", fg=COLORS["success"])
        else:
            self.status_label.config(text="● Bağlı Değil", fg=COLORS["error"])

    def _on_connect(self):
        self.connect_btn.config(state="disabled", text="Bağlanıyor...")
        self._log("Bağlantı kuruluyor...", "info")
        def do_connect():
            success = self.client.connect()
            self.after(0, lambda: self._on_connect_done(success))
        threading.Thread(target=do_connect, daemon=True).start()

    def _on_connect_done(self, success: bool):
        self.connect_btn.config(state="normal", text="Bağlan")
        if success:
            self._set_ui_state(connected=True)
            self._log("Bağlantı kuruldu", "success")
        else:
            self._set_ui_state(connected=False)
            self._log("Bağlantı başarısız!", "error")

    # --- Log & Results helpers ---

    def _log(self, message: str, level: str = "info"):
        if not hasattr(self, "log_text"):
            return
        tag = level
        prefix = {"success": "✓ ", "error": "✗ ", "info": "→ "}.get(level, "→ ")
        self.log_text.config(state="normal")
        self.log_text.insert("end", f"{prefix}{message}\n", tag)
        self.log_text.see("end")
        self.log_text.config(state="disabled")

    def _add_result_row(self, il: str, ilce: str, mahalle: str, cadde: str,
                         bina: str, bbk: str, koordinat: str = ""):
        if not hasattr(self, "result_tree"):
            return
        tarih = datetime.now().strftime("%d.%m.%Y")
        self.result_tree.insert("", "end", values=(il, ilce, mahalle, cadde, bina, bbk, koordinat, tarih))

    def _update_last_result_koordinat(self, koordinat: str):
        """Update the koordinat column of the last inserted result row."""
        if not hasattr(self, "result_tree"):
            return
        children = self.result_tree.get_children()
        if children:
            last = children[-1]
            vals = list(self.result_tree.item(last, "values"))
            if len(vals) >= 8:
                vals[6] = koordinat
                self.result_tree.item(last, values=vals)

    # --- Results Panel (bottom) ---

    def _build_results_panel(self):
        panel = tk.Frame(self, bg=COLORS["bg"])
        panel.pack(fill="both", expand=False, side="bottom")
        tk.Frame(panel, bg=COLORS["input_border"], height=1).pack(fill="x")
        content = tk.Frame(panel, bg=COLORS["bg"], height=200)
        content.pack(fill="x")
        content.pack_propagate(False)

        # Log panel (left)
        log_frame = tk.Frame(content, bg=COLORS["bg"])
        log_frame.pack(side="left", fill="both", expand=False)
        log_frame.config(width=320)
        log_frame.pack_propagate(False)
        tk.Label(log_frame, text="GÜNLÜK", bg=COLORS["bg"],
                 fg=COLORS["text_dim"], font=("Segoe UI", 8, "bold")).pack(
            anchor="w", padx=8, pady=(4, 0))
        self.log_text = tk.Text(log_frame, bg=COLORS["bg"], fg=COLORS["text"],
                                 font=("Consolas", 9), bd=0, wrap="word",
                                 state="disabled", padx=8, pady=4)
        self.log_text.pack(fill="both", expand=True)
        self.log_text.tag_config("success", foreground=COLORS["success"])
        self.log_text.tag_config("error", foreground=COLORS["error"])
        self.log_text.tag_config("info", foreground=COLORS["info"])

        tk.Frame(content, bg=COLORS["input_border"], width=1).pack(side="left", fill="y")

        # Treeview (right)
        right = tk.Frame(content, bg=COLORS["bg"])
        right.pack(side="left", fill="both", expand=True)
        header = tk.Frame(right, bg=COLORS["bg"])
        header.pack(fill="x", padx=8, pady=(4, 0))
        tk.Label(header, text="SONUÇLAR", bg=COLORS["bg"],
                 fg=COLORS["text_dim"], font=("Segoe UI", 8, "bold")).pack(side="left")
        tk.Button(header, text="Temizle", bg=COLORS["panel"], fg=COLORS["text"],
                  font=("Segoe UI", 8), bd=0, padx=8, pady=2, cursor="hand2",
                  command=self._on_clear_results).pack(side="right", padx=(4, 0))
        tk.Button(header, text="Excel Kaydet", bg=COLORS["panel"], fg=COLORS["text"],
                  font=("Segoe UI", 8), bd=0, padx=8, pady=2, cursor="hand2",
                  command=self._on_export_results).pack(side="right")

        cols = ("il", "ilce", "mahalle", "cadde", "bina", "bbk", "koordinat", "tarih")
        self.result_tree = ttk.Treeview(right, columns=cols, show="headings", height=6)
        for col, heading, width in [
            ("il", "İl", 80), ("ilce", "İlçe", 80), ("mahalle", "Mahalle", 90),
            ("cadde", "Cadde", 90), ("bina", "Bina", 45), ("bbk", "BBK Kodu", 100),
            ("koordinat", "Koordinat", 160), ("tarih", "Tarih", 80),
        ]:
            self.result_tree.heading(col, text=heading)
            self.result_tree.column(col, width=width, minwidth=40)
        self.result_tree.pack(fill="both", expand=True, padx=8, pady=(4, 8))

    def _on_clear_results(self):
        self.log_text.config(state="normal")
        self.log_text.delete("1.0", "end")
        self.log_text.config(state="disabled")
        for item in self.result_tree.get_children():
            self.result_tree.delete(item)
        self._log("Sonuçlar temizlendi", "info")

    def _on_export_results(self):
        items = self.result_tree.get_children()
        if not items:
            self._log("Dışa aktarılacak sonuç yok", "error")
            return
        path = filedialog.asksaveasfilename(
            title="Sonuçları Kaydet",
            defaultextension=".xlsx",
            filetypes=[("Excel dosyası", "*.xlsx")],
            initialfile=f"BBK_Sonuclar_{datetime.now().strftime('%Y%m%d_%H%M')}.xlsx",
        )
        if not path:
            return
        rows = [self.result_tree.item(item)["values"] for item in items]
        df = pd.DataFrame(rows, columns=["İl", "İlçe", "Mahalle", "Cadde", "Bina", "BBK Kodu", "Koordinat", "Tarih"])
        df.to_excel(path, index=False)
        self._log(f"Sonuçlar kaydedildi: {os.path.basename(path)}", "success")

    # --- Notebook ---

    def _build_notebook(self):
        self.notebook = ttk.Notebook(self)
        self.notebook.pack(fill="both", expand=True, padx=0, pady=0)
        self._build_manual_tab()
        self._build_address_tab()
        self._build_batch_tab()
        self._build_coord_tab()

    # --- Tab 1: Manuel Giris ---

    def _build_manual_tab(self):
        tab = ttk.Frame(self.notebook)
        self.notebook.add(tab, text="  Manuel Giriş  ")

        row1 = ttk.Frame(tab)
        row1.pack(fill="x", padx=16, pady=(16, 4))

        f_il = ttk.Frame(row1)
        f_il.pack(side="left", fill="x", expand=True, padx=(0, 6))
        ttk.Label(f_il, text="İL", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_il = ttk.Combobox(f_il, values=IL_NAMES, state="readonly", width=25)
        self.cb_il.pack(fill="x", pady=(2, 0))
        self.cb_il.bind("<<ComboboxSelected>>", self._on_il_selected)

        f_ilce = ttk.Frame(row1)
        f_ilce.pack(side="left", fill="x", expand=True, padx=6)
        ttk.Label(f_ilce, text="İLÇE", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_ilce = ttk.Combobox(f_ilce, state="disabled", width=25)
        self.cb_ilce.pack(fill="x", pady=(2, 0))
        self.cb_ilce.bind("<<ComboboxSelected>>", self._on_ilce_selected)

        f_vl = ttk.Frame(row1)
        f_vl.pack(side="left", fill="x", expand=True, padx=(6, 0))
        ttk.Label(f_vl, text="KÖY/BUCAK", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_vilayet = ttk.Combobox(f_vl, state="disabled", width=25)
        self.cb_vilayet.pack(fill="x", pady=(2, 0))
        self.cb_vilayet.bind("<<ComboboxSelected>>", self._on_vilayet_selected)

        row2 = ttk.Frame(tab)
        row2.pack(fill="x", padx=16, pady=4)

        f_mah = ttk.Frame(row2)
        f_mah.pack(side="left", fill="x", expand=True, padx=(0, 6))
        ttk.Label(f_mah, text="MAHALLE", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_mahalle = ttk.Combobox(f_mah, state="disabled", width=25)
        self.cb_mahalle.pack(fill="x", pady=(2, 0))
        self.cb_mahalle.bind("<<ComboboxSelected>>", self._on_mahalle_selected)

        f_cad = ttk.Frame(row2)
        f_cad.pack(side="left", fill="x", expand=True, padx=6)
        ttk.Label(f_cad, text="CADDE/SOKAK", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_cadde = ttk.Combobox(f_cad, state="disabled", width=25)
        self.cb_cadde.pack(fill="x", pady=(2, 0))
        self.cb_cadde.bind("<<ComboboxSelected>>", self._on_cadde_selected)

        f_bina = ttk.Frame(row2)
        f_bina.pack(side="left", fill="x", expand=True, padx=(6, 0))
        ttk.Label(f_bina, text="BİNA", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_bina = ttk.Combobox(f_bina, state="disabled", width=25)
        self.cb_bina.pack(fill="x", pady=(2, 0))
        self.cb_bina.bind("<<ComboboxSelected>>", self._on_bina_selected)

        # Row 3: Ic Kapi
        row3 = ttk.Frame(tab)
        row3.pack(fill="x", padx=16, pady=4)

        f_ick = ttk.Frame(row3)
        f_ick.pack(side="left", fill="x", expand=False, padx=(0, 6))
        ttk.Label(f_ick, text="İÇ KAPI / DAİRE", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(anchor="w")
        self.cb_ickapi = ttk.Combobox(f_ick, state="disabled", width=20)
        self.cb_ickapi.pack(fill="x", pady=(2, 0))

        self.bbk_btn = tk.Button(row3, text="Adres Kodunu Bul", bg=COLORS["accent"],
                                  fg=COLORS["text"], font=("Segoe UI", 12, "bold"),
                                  bd=0, padx=24, pady=8, cursor="hand2",
                                  activebackground="#8CA42D", activeforeground=COLORS["text"],
                                  command=self._on_find_bbk)
        self.bbk_btn.pack(side="left", padx=(12, 0))

        # Row 4: Result display (copyable Entry)
        row4 = ttk.Frame(tab)
        row4.pack(fill="x", padx=16, pady=(8, 2))

        self.bbk_result_entry = tk.Entry(row4, bg=COLORS["bg"], fg=COLORS["success"],
                                          font=("Consolas", 18, "bold"), bd=0,
                                          readonlybackground=COLORS["bg"], state="readonly")
        self.bbk_result_entry.pack(fill="x")

        # Row 5: Koordinat display (copyable Entry, same style)
        row5 = ttk.Frame(tab)
        row5.pack(fill="x", padx=16, pady=(2, 4))

        self.manual_coord_entry = tk.Entry(row5, bg=COLORS["bg"], fg=COLORS["success"],
                                            font=("Consolas", 18, "bold"), bd=0,
                                            readonlybackground=COLORS["bg"], state="readonly")
        self.manual_coord_entry.pack(fill="x")

    def _load_dropdown(self, fetch_fn, args, combobox, data_key, auto_advance_cb=None):
        combobox.set("")
        combobox.config(state="disabled")
        def do_fetch():
            items = fetch_fn(*args)
            self.after(0, lambda: self._populate_dropdown(
                combobox, items, data_key, auto_advance_cb))
        threading.Thread(target=do_fetch, daemon=True).start()

    def _populate_dropdown(self, combobox, items, data_key, auto_advance_cb):
        self._dropdown_data[data_key] = items
        if not items:
            combobox.config(values=[], state="disabled")
            self._log(f"{data_key} listesi boş", "error")
            return
        display = [item["text"] for item in items]
        combobox.config(values=display, state="readonly")
        self._log(f"{data_key} listesi yüklendi ({len(items)} kayıt)", "info")

        # Auto-advance: single option
        if len(items) == 1 and auto_advance_cb:
            combobox.current(0)
            self._log(f"{data_key} otomatik seçildi: {items[0]['text']}", "info")
            auto_advance_cb(None)
            return

        # Auto-fill from coordinate copy
        if self._autofill_target and data_key in self._autofill_target:
            target = self._autofill_target[data_key]
            if target:
                match = self.matcher.best_match(target, items, threshold=0.5)
                if match:
                    idx = next((i for i, item in enumerate(items) if item["value"] == match["value"]), -1)
                    if idx >= 0:
                        combobox.current(idx)
                        self._log(f"{data_key} otomatik eşleştirildi: {match['text']}", "info")
                        # Trigger next step
                        handlers = {
                            "ilce": self._on_ilce_selected,
                            "mahalle": self._on_mahalle_selected,
                            "cadde": self._on_cadde_selected,
                        }
                        if data_key in handlers:
                            handlers[data_key](None)

    def _get_selected_value(self, combobox, data_key) -> str | None:
        idx = combobox.current()
        items = self._dropdown_data.get(data_key, [])
        if 0 <= idx < len(items):
            return items[idx]["value"]
        return None

    def _clear_dropdowns_after(self, level: str):
        order = ["ilce", "vilayet", "mahalle", "cadde", "bina", "ickapi"]
        combos = {
            "ilce": self.cb_ilce, "vilayet": self.cb_vilayet,
            "mahalle": self.cb_mahalle, "cadde": self.cb_cadde,
            "bina": self.cb_bina, "ickapi": self.cb_ickapi,
        }
        clearing = False
        for key in order:
            if clearing:
                combos[key].set("")
                combos[key].config(values=[], state="disabled")
                self._dropdown_data.pop(key, None)
            if key == level:
                clearing = True
        self.bbk_result_entry.config(state="normal")
        self.bbk_result_entry.delete(0, "end")
        self.bbk_result_entry.config(state="readonly")
        self.manual_coord_entry.config(state="normal")
        self.manual_coord_entry.delete(0, "end")
        self.manual_coord_entry.config(state="readonly")

    def _on_il_selected(self, event=None):
        il_name = self.cb_il.get()
        il_id = IL_MAP.get(il_name)
        if il_id is None:
            return
        self._clear_dropdowns_after("il")
        self._log(f"İl seçildi: {il_name}", "info")
        self._load_dropdown(self.client.get_ilce_list, (il_id,),
                            self.cb_ilce, "ilce")

    def _on_ilce_selected(self, event=None):
        val = self._get_selected_value(self.cb_ilce, "ilce")
        if not val:
            return
        self._clear_dropdowns_after("ilce")
        self._log(f"İlçe seçildi: {self.cb_ilce.get()}", "info")
        self._load_dropdown(self.client.get_vilayet_list, (int(val),),
                            self.cb_vilayet, "vilayet",
                            auto_advance_cb=self._on_vilayet_selected)

    def _on_vilayet_selected(self, event=None):
        val = self._get_selected_value(self.cb_vilayet, "vilayet")
        if not val:
            return
        self._clear_dropdowns_after("vilayet")
        self._log(f"Köy/Bucak seçildi: {self.cb_vilayet.get()}", "info")
        self._load_dropdown(self.client.get_mahalle_list, (int(val),),
                            self.cb_mahalle, "mahalle")

    def _on_mahalle_selected(self, event=None):
        val = self._get_selected_value(self.cb_mahalle, "mahalle")
        if not val:
            return
        self._clear_dropdowns_after("mahalle")
        self._log(f"Mahalle seçildi: {self.cb_mahalle.get()}", "info")
        self._load_dropdown(self.client.get_cadde_list, (int(val),),
                            self.cb_cadde, "cadde")

    def _on_cadde_selected(self, event=None):
        val = self._get_selected_value(self.cb_cadde, "cadde")
        if not val:
            return
        self._clear_dropdowns_after("cadde")
        self._log(f"Cadde seçildi: {self.cb_cadde.get()}", "info")
        self._load_dropdown(self.client.get_bina_list, (int(val),),
                            self.cb_bina, "bina")

    def _on_bina_selected(self, event=None):
        bbk = self._get_selected_value(self.cb_bina, "bina")
        if not bbk:
            return
        self._clear_dropdowns_after("bina")
        self._log(f"Bina seçildi: {self.cb_bina.get()} (BBK: {bbk})", "info")
        self._load_dropdown(self.client.get_ickapi_list, (bbk,),
                            self.cb_ickapi, "ickapi",
                            auto_advance_cb=self._on_ickapi_auto)

    def _on_ickapi_auto(self, event=None):
        """Auto-advance when single ic kapi option."""
        pass  # Just select it, user clicks button to get code

    def _on_find_bbk(self):
        # Address code is in ickapi's value field
        adres_kodu = self._get_selected_value(self.cb_ickapi, "ickapi")
        if not adres_kodu:
            self._log("Lütfen bina ve iç kapı seçin", "error")
            return
        bbk = self._get_selected_value(self.cb_bina, "bina") or ""
        display = f"Adres Kodu: {adres_kodu}"
        self.bbk_result_entry.config(state="normal", fg=COLORS["success"],
                                      readonlybackground=COLORS["result_bg"])
        self.bbk_result_entry.delete(0, "end")
        self.bbk_result_entry.insert(0, display)
        self.bbk_result_entry.config(state="readonly")
        self._log(f"Adres kodu bulundu: {adres_kodu} (Bina BBK: {bbk})", "success")
        self._add_result_row(
            self.cb_il.get(), self.cb_ilce.get(), self.cb_mahalle.get(),
            self.cb_cadde.get(), self.cb_bina.get(), adres_kodu)
        # Koordinat lookup
        self.manual_coord_entry.config(state="normal", fg=COLORS["text_dim"])
        self.manual_coord_entry.delete(0, "end")
        self.manual_coord_entry.insert(0, "Koordinat aranıyor...")
        self.manual_coord_entry.config(state="readonly")
        il_val = self.cb_il.get()
        ilce_val = self.cb_ilce.get()
        mahalle_val = self.cb_mahalle.get()
        cadde_val = self.cb_cadde.get()
        bina_val = self.cb_bina.get()
        def do_coord():
            lat, lon = CoordinateResolver.forward_geocode(il_val, ilce_val, mahalle_val, cadde_val, bina_val)
            self.after(0, lambda: self._on_manual_coord_result(lat, lon))
        threading.Thread(target=do_coord, daemon=True).start()

    def _on_manual_coord_result(self, lat: str, lon: str):
        if lat and lon:
            coord_str = f"{lat}, {lon}"
            self.manual_coord_entry.config(state="normal", fg=COLORS["success"],
                                            readonlybackground=COLORS["result_bg"])
            self.manual_coord_entry.delete(0, "end")
            self.manual_coord_entry.insert(0, f"Koordinat:  {coord_str}")
            self.manual_coord_entry.config(state="readonly")
            self._update_last_result_koordinat(coord_str)
            self._log(f"Koordinat bulundu: {coord_str}", "info")
        else:
            self.manual_coord_entry.config(state="normal", fg=COLORS["text_dim"],
                                            readonlybackground=COLORS["bg"])
            self.manual_coord_entry.delete(0, "end")
            self.manual_coord_entry.insert(0, "Koordinat bulunamadı")
            self.manual_coord_entry.config(state="readonly")

    # --- Tab 2: Adresle Ara ---

    def _build_address_tab(self):
        tab = ttk.Frame(self.notebook)
        self.notebook.add(tab, text="  Adresle Ara  ")

        # Info label
        ttk.Label(tab, text="Google Maps adresini yapıştırın:",
                  font=("Segoe UI", 10), foreground=COLORS["text_dim"]).pack(
            anchor="w", padx=16, pady=(16, 4))

        # Address input - large text entry
        input_frame = tk.Frame(tab, bg=COLORS["bg"])
        input_frame.pack(fill="x", padx=16, pady=(0, 8))

        self.addr_entry = tk.Entry(input_frame, bg=COLORS["panel"], fg=COLORS["text"],
                                    font=("Segoe UI", 12), bd=1, insertbackground=COLORS["text"])
        self.addr_entry.pack(fill="x", side="left", expand=True, ipady=6)
        self.addr_entry.insert(0, "Telsizler, Beşik Sk. No:41 D:3, 34410 Kağıthane/İstanbul")
        self.addr_entry.bind("<Return>", lambda e: self._on_address_search())

        self.addr_search_btn = tk.Button(input_frame, text="Ara", bg=COLORS["accent"],
                                          fg=COLORS["text"], font=("Segoe UI", 11, "bold"),
                                          bd=0, padx=20, pady=6, cursor="hand2",
                                          activebackground="#8CA42D",
                                          command=self._on_address_search)
        self.addr_search_btn.pack(side="left", padx=(8, 0))

        # Parsed result display
        row_parsed = ttk.Frame(tab)
        row_parsed.pack(fill="x", padx=16, pady=(4, 8))

        self.addr_parsed_labels = {}
        for field, label in [("il", "İL"), ("ilce", "İLÇE"), ("mahalle", "MAHALLE"),
                              ("cadde", "CADDE"), ("bina", "BİNA")]:
            f = ttk.Frame(row_parsed)
            f.pack(side="left", fill="x", expand=True, padx=(0, 8))
            ttk.Label(f, text=label, font=("Segoe UI", 8),
                      foreground=COLORS["text_dim"]).pack(anchor="w")
            lbl = tk.Label(f, text="—", bg=COLORS["panel"], fg=COLORS["text"],
                           font=("Segoe UI", 10), anchor="w", padx=6, pady=3)
            lbl.pack(fill="x", pady=(2, 0))
            self.addr_parsed_labels[field] = lbl

        # Result display (copyable Entry)
        self.addr_result_entry = tk.Entry(tab, bg=COLORS["bg"], fg=COLORS["success"],
                                           font=("Consolas", 18, "bold"), bd=0,
                                           readonlybackground=COLORS["bg"], state="readonly")
        self.addr_result_entry.pack(fill="x", padx=16, pady=(8, 2))

        # Koordinat display (copyable Entry, same style)
        self.addr_coord_entry = tk.Entry(tab, bg=COLORS["bg"], fg=COLORS["success"],
                                          font=("Consolas", 18, "bold"), bd=0,
                                          readonlybackground=COLORS["bg"], state="readonly")
        self.addr_coord_entry.pack(fill="x", padx=16, pady=(2, 4))

        # Action buttons
        btn_frame = ttk.Frame(tab)
        btn_frame.pack(fill="x", padx=16, pady=(4, 8))

        self.addr_copy_btn = tk.Button(btn_frame, text="Manuel Giriş'e Kopyala",
                                        bg=COLORS["panel"], fg=COLORS["text"],
                                        font=("Segoe UI", 10), bd=0, padx=16, pady=4,
                                        cursor="hand2", state="disabled",
                                        command=self._on_address_copy_to_manual)
        self.addr_copy_btn.pack(side="left")

    def _on_address_search(self):
        addr_text = self.addr_entry.get().strip()
        if not addr_text:
            self._log("Adres giriniz", "error")
            return
        if not self.client.connected:
            self._log("Önce bağlantı kurun", "error")
            return

        # Parse address
        parsed = AddressParser.parse(addr_text)
        for field in ("il", "ilce", "mahalle", "cadde", "bina"):
            val = parsed.get(field, "")
            self.addr_parsed_labels[field].config(text=val if val else "—")

        self._log(f"Adres ayrıştırıldı: {parsed['il']} / {parsed['ilce']} / {parsed['mahalle']} / {parsed['cadde']} / {parsed['bina']}", "info")

        # Validate
        if not parsed["il"] or not parsed["ilce"]:
            self._log("Adres formatı tanınamadı. Örnek: Mahalle, Cadde No:X, İlçe/İl", "error")
            self.addr_result_entry.config(state="normal")
            self.addr_result_entry.delete(0, "end")
            self.addr_result_entry.config(state="readonly")
            self.addr_copy_btn.config(state="disabled")
            return

        self.addr_search_btn.config(state="disabled", text="Aranıyor...")
        self.addr_result_entry.config(state="normal")
        self.addr_result_entry.delete(0, "end")
        self.addr_result_entry.config(state="readonly")
        self._addr_parsed = parsed

        def do_search():
            result = self._search_address(parsed)
            self.after(0, lambda: self._on_address_result(result))

        threading.Thread(target=do_search, daemon=True).start()

    def _search_address(self, parsed: dict) -> dict:
        """Search DASK API with parsed address components. Returns bbk_kodu or error."""
        result = {"bbk_kodu": "", "durum": ""}
        matcher = self.matcher
        client = self.client

        # Il
        il_name = parsed["il"].upper()
        il_id = None
        for map_name, map_id in IL_MAP.items():
            if FuzzyMatcher.normalize(il_name) == FuzzyMatcher.normalize(map_name):
                il_id = map_id
                break
        if il_id is None:
            result["durum"] = f"İl bulunamadı: {parsed['il']}"
            return result

        # Ilce
        ilce_list = client.get_ilce_list(il_id)
        ilce_match = matcher.best_match(parsed["ilce"], ilce_list, threshold=0.5)
        if not ilce_match:
            result["durum"] = f"İlçe bulunamadı: {parsed['ilce']}"
            return result

        # Vilayet
        vilayet_list = client.get_vilayet_list(int(ilce_match["value"]))
        if not vilayet_list:
            result["durum"] = "Köy/Bucak listesi alınamadı"
            return result
        vilayet_id = vilayet_list[0]["value"]

        # Mahalle
        mahalle_list = client.get_mahalle_list(int(vilayet_id))
        mahalle_match = matcher.best_match(parsed["mahalle"], mahalle_list, threshold=0.5) if parsed["mahalle"] else None
        if not mahalle_match:
            result["durum"] = f"Mahalle bulunamadı: {parsed['mahalle']}"
            return result

        # Cadde
        cadde_list = client.get_cadde_list(int(mahalle_match["value"]))
        cadde_match = matcher.best_match(parsed["cadde"], cadde_list, threshold=0.5) if parsed["cadde"] else None
        if not cadde_match:
            result["durum"] = f"Cadde bulunamadı: {parsed['cadde']}"
            return result

        # Bina
        bina_list = client.get_bina_list(int(cadde_match["value"]))
        bina_str = parsed["bina"]
        bina_match = None
        if bina_str:
            for b in bina_list:
                if b["text"].strip() == bina_str:
                    bina_match = b
                    break
            if not bina_match:
                bina_match = matcher.best_match(bina_str, bina_list, threshold=0.7)
        if not bina_match:
            result["durum"] = f"Bina bulunamadı: {parsed['bina']}"
            return result

        # Ic kapi
        ickapi_list = client.get_ickapi_list(bina_match["value"])
        if ickapi_list:
            adres_kodu = ickapi_list[0]["value"]
            if adres_kodu:
                result["bbk_kodu"] = adres_kodu
                result["durum"] = "Başarılı"
                return result

        result["bbk_kodu"] = bina_match["value"]
        result["durum"] = "Başarılı (bina kodu)"
        return result

    def _on_address_result(self, result: dict):
        self.addr_search_btn.config(state="normal", text="Ara")
        if result["bbk_kodu"]:
            self.addr_result_entry.config(state="normal", fg=COLORS["success"],
                                           readonlybackground=COLORS["result_bg"])
            self.addr_result_entry.delete(0, "end")
            self.addr_result_entry.insert(0, f"Adres Kodu: {result['bbk_kodu']}")
            self.addr_result_entry.config(state="readonly")
            self._log(f"Adres kodu bulundu: {result['bbk_kodu']}", "success")
            parsed = self._addr_parsed
            self._add_result_row(
                parsed.get("il", ""), parsed.get("ilce", ""),
                parsed.get("mahalle", ""), parsed.get("cadde", ""),
                parsed.get("bina", ""), result["bbk_kodu"])
            self.addr_copy_btn.config(state="normal")
            # Koordinat lookup
            self.addr_coord_entry.config(state="normal", fg=COLORS["text_dim"])
            self.addr_coord_entry.delete(0, "end")
            self.addr_coord_entry.insert(0, "Koordinat aranıyor...")
            self.addr_coord_entry.config(state="readonly")
            def do_coord():
                lat, lon = CoordinateResolver.forward_geocode(
                    parsed.get("il", ""), parsed.get("ilce", ""),
                    parsed.get("mahalle", ""), parsed.get("cadde", ""),
                    parsed.get("bina", ""))
                self.after(0, lambda: self._on_addr_coord_result(lat, lon))
            threading.Thread(target=do_coord, daemon=True).start()
        else:
            self.addr_result_entry.config(state="normal", fg=COLORS["error"],
                                           readonlybackground=COLORS["bg"])
            self.addr_result_entry.delete(0, "end")
            self.addr_result_entry.insert(0, result["durum"])
            self.addr_result_entry.config(state="readonly")
            self.addr_coord_entry.config(state="normal")
            self.addr_coord_entry.delete(0, "end")
            self.addr_coord_entry.config(state="readonly")
            self._log(f"HATA: {result['durum']}", "error")
            self.addr_copy_btn.config(state="disabled")

    def _on_addr_coord_result(self, lat: str, lon: str):
        if lat and lon:
            coord_str = f"{lat}, {lon}"
            self.addr_coord_entry.config(state="normal", fg=COLORS["success"],
                                          readonlybackground=COLORS["result_bg"])
            self.addr_coord_entry.delete(0, "end")
            self.addr_coord_entry.insert(0, f"Koordinat:  {coord_str}")
            self.addr_coord_entry.config(state="readonly")
            self._update_last_result_koordinat(coord_str)
            self._log(f"Koordinat bulundu: {coord_str}", "info")
        else:
            self.addr_coord_entry.config(state="normal", fg=COLORS["text_dim"],
                                          readonlybackground=COLORS["bg"])
            self.addr_coord_entry.delete(0, "end")
            self.addr_coord_entry.insert(0, "Koordinat bulunamadı")
            self.addr_coord_entry.config(state="readonly")

    def _on_address_copy_to_manual(self):
        if not hasattr(self, "_addr_parsed") or not self._addr_parsed:
            return
        parsed = self._addr_parsed
        self._autofill_target = {
            "ilce": parsed.get("ilce", ""),
            "mahalle": parsed.get("mahalle", ""),
            "cadde": parsed.get("cadde", ""),
        }
        il_name = parsed.get("il", "").upper()
        best_il = None
        best_score = 0
        for name in IL_MAP:
            score = difflib.SequenceMatcher(
                None, FuzzyMatcher.normalize(il_name), FuzzyMatcher.normalize(name)
            ).ratio()
            if score > best_score:
                best_score = score
                best_il = name
        if best_il and best_score >= 0.5:
            self.notebook.select(0)
            idx = IL_NAMES.index(best_il) if best_il in IL_NAMES else -1
            if idx >= 0:
                self.cb_il.current(idx)
                self._on_il_selected()
                self._log(f"Adres Manuel Giriş'e aktarıldı: {best_il}", "info")

    # --- Tab 3: Toplu Islem (Batch) ---

    def _build_batch_tab(self):
        tab = ttk.Frame(self.notebook)
        self.notebook.add(tab, text="  Toplu İşlem (Excel)  ")

        row_file = ttk.Frame(tab)
        row_file.pack(fill="x", padx=16, pady=(16, 8))
        self.batch_file_btn = tk.Button(row_file, text="Dosya Seç", bg=COLORS["panel"],
                                         fg=COLORS["text"], font=("Segoe UI", 10),
                                         bd=0, padx=12, pady=4, cursor="hand2",
                                         command=self._on_batch_file_select)
        self.batch_file_btn.pack(side="left")
        self.batch_file_label = ttk.Label(row_file, text="Dosya seçilmedi",
                                           foreground=COLORS["text_dim"])
        self.batch_file_label.pack(side="left", padx=(12, 0))

        row_ctrl = ttk.Frame(tab)
        row_ctrl.pack(fill="x", padx=16, pady=4)
        ttk.Label(row_ctrl, text="İstekler arası gecikme (sn):",
                  foreground=COLORS["text_dim"]).pack(side="left")
        self.batch_delay_var = tk.DoubleVar(value=1.5)
        self.batch_delay_spin = tk.Spinbox(row_ctrl, from_=0.5, to=5.0, increment=0.5,
                                            textvariable=self.batch_delay_var, width=5,
                                            bg=COLORS["panel"], fg=COLORS["text"],
                                            font=("Segoe UI", 10), bd=1,
                                            buttonbackground=COLORS["panel"])
        self.batch_delay_spin.pack(side="left", padx=(8, 0))

        self.batch_start_btn = tk.Button(row_ctrl, text="Başlat", bg=COLORS["accent"],
                                          fg="#ffffff", font=("Segoe UI", 10, "bold"),
                                          bd=0, padx=16, pady=4, cursor="hand2",
                                          command=self._on_batch_start)
        self.batch_start_btn.pack(side="left", padx=(24, 4))
        self.batch_stop_btn = tk.Button(row_ctrl, text="Durdur", bg=COLORS["accent"],
                                         fg=COLORS["text"], font=("Segoe UI", 10, "bold"),
                                         bd=0, padx=16, pady=4, cursor="hand2",
                                         state="disabled", command=self._on_batch_stop)
        self.batch_stop_btn.pack(side="left", padx=4)

        row_prog = ttk.Frame(tab)
        row_prog.pack(fill="x", padx=16, pady=(8, 4))
        self.batch_progress = ttk.Progressbar(row_prog, mode="determinate")
        self.batch_progress.pack(fill="x", side="left", expand=True, padx=(0, 12))
        self.batch_progress_label = ttk.Label(row_prog, text="0 / 0",
                                               foreground=COLORS["text_dim"])
        self.batch_progress_label.pack(side="left")

        self._batch_file_path = None
        self._batch_df = None

    def _on_batch_file_select(self):
        path = filedialog.askopenfilename(
            title="Excel veya CSV Dosyası Seçin",
            filetypes=[("Excel dosyaları", "*.xlsx *.xls"),
                       ("CSV dosyaları", "*.csv"), ("Tüm dosyalar", "*.*")])
        if not path:
            return
        try:
            self._batch_df = BatchProcessor.load_file(path)
            self._batch_file_path = path
            fname = os.path.basename(path)
            count = len(self._batch_df)
            self.batch_file_label.config(text=f"{fname} ({count} satır)")
            self.batch_progress.config(maximum=count, value=0)
            self.batch_progress_label.config(text=f"0 / {count}")
            self._log(f"Dosya yüklendi: {fname} ({count} satır)", "success")
        except ValueError as e:
            self._batch_file_path = None
            self._batch_df = None
            self.batch_file_label.config(text="Dosya seçilmedi")
            self._log(f"HATA: {e}", "error")

    def _on_batch_start(self):
        if self._batch_df is None or self._batch_file_path is None:
            self._log("Önce bir dosya seçin", "error")
            return
        if not self.client.connected:
            self._log("Önce bağlantı kurun", "error")
            return
        self.batch_stop_event.clear()
        self.batch_start_btn.config(state="disabled")
        self.batch_stop_btn.config(state="normal")
        self.batch_file_btn.config(state="disabled")
        self.batch_delay_spin.config(state="disabled")
        delay = self.batch_delay_var.get()
        df = self._batch_df.copy()

        def do_batch():
            total = len(df)
            df["bbk_kodu"] = ""
            df["durum"] = ""
            for idx in range(total):
                if self.batch_stop_event.is_set():
                    self.after(0, lambda: self._log("Toplu işlem durduruldu", "info"))
                    break
                row = df.iloc[idx]
                result = BatchProcessor.process_row(row, self.client, self.matcher)
                df.at[df.index[idx], "bbk_kodu"] = result["bbk_kodu"]
                df.at[df.index[idx], "durum"] = result["durum"]
                current = idx + 1
                is_success = result["bbk_kodu"] != ""
                self.after(0, lambda c=current, t=total, r=result, rw=row, s=is_success:
                           self._batch_progress_update(c, t, r, rw, s))
                if idx < total - 1 and not self.batch_stop_event.is_set():
                    time.sleep(delay)
            if not df["bbk_kodu"].eq("").all():
                output = BatchProcessor.save_results(df, self._batch_file_path)
                self.after(0, lambda: self._log(
                    f"Sonuçlar kaydedildi: {os.path.basename(output)}", "success"))
            self.after(0, self._batch_done)

        threading.Thread(target=do_batch, daemon=True).start()

    def _batch_progress_update(self, current, total, result, row, is_success):
        self.batch_progress.config(value=current)
        self.batch_progress_label.config(text=f"{current} / {total}")
        if is_success:
            self._log(f"[{current}/{total}] {row.get('il','')} / {row.get('ilce','')} → {result['bbk_kodu']}", "success")
            self._add_result_row(str(row.get("il", "")), str(row.get("ilce", "")),
                str(row.get("mahalle", "")), str(row.get("cadde", "")),
                str(row.get("bina", "")), result["bbk_kodu"])
        else:
            self._log(f"[{current}/{total}] {result['durum']}", "error")

    def _batch_done(self):
        self.batch_start_btn.config(state="normal")
        self.batch_stop_btn.config(state="disabled")
        self.batch_file_btn.config(state="normal")
        self.batch_delay_spin.config(state="normal")

    def _on_batch_stop(self):
        self.batch_stop_event.set()
        self.batch_stop_btn.config(state="disabled")

    # --- Tab 3: Koordinat ---

    def _build_coord_tab(self):
        tab = ttk.Frame(self.notebook)
        self.notebook.add(tab, text="  Koordinat  ")

        # Google Maps paste row
        row_paste = ttk.Frame(tab)
        row_paste.pack(fill="x", padx=16, pady=(16, 4))
        ttk.Label(row_paste, text="Google Maps Koordinat (yapıştır):", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(side="left")
        self.coord_paste = tk.Entry(row_paste, bg=COLORS["panel"], fg=COLORS["text"],
                                     font=("Segoe UI", 11), bd=1, insertbackground=COLORS["text"],
                                     width=40)
        self.coord_paste.pack(side="left", padx=(8, 8))
        self.coord_paste.insert(0, "41.080130186456174, 28.997926936128586")
        self.coord_paste.bind("<Return>", lambda e: self._on_coord_paste())
        tk.Button(row_paste, text="Uygula", bg=COLORS["panel"], fg=COLORS["text"],
                  font=("Segoe UI", 9), bd=0, padx=10, pady=2, cursor="hand2",
                  command=self._on_coord_paste).pack(side="left")

        # Separate lat/lon row
        row_input = ttk.Frame(tab)
        row_input.pack(fill="x", padx=16, pady=(4, 8))
        ttk.Label(row_input, text="ENLEM", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(side="left")
        self.coord_lat = tk.Entry(row_input, bg=COLORS["panel"], fg=COLORS["text"],
                                   font=("Segoe UI", 11), bd=1, insertbackground=COLORS["text"],
                                   width=18)
        self.coord_lat.pack(side="left", padx=(4, 16))
        self.coord_lat.insert(0, "41.080130")
        ttk.Label(row_input, text="BOYLAM", font=("Segoe UI", 9),
                  foreground=COLORS["text_dim"]).pack(side="left")
        self.coord_lon = tk.Entry(row_input, bg=COLORS["panel"], fg=COLORS["text"],
                                   font=("Segoe UI", 11), bd=1, insertbackground=COLORS["text"],
                                   width=18)
        self.coord_lon.pack(side="left", padx=(4, 16))
        self.coord_lon.insert(0, "28.997926")
        self.coord_search_btn = tk.Button(row_input, text="Ara", bg=COLORS["accent"],
                                           fg=COLORS["text"], font=("Segoe UI", 10, "bold"),
                                           bd=0, padx=16, pady=4, cursor="hand2",
                                           activebackground="#8CA42D",
                                           command=self._on_coord_search)
        self.coord_search_btn.pack(side="left")

        row_result = ttk.Frame(tab)
        row_result.pack(fill="x", padx=16, pady=8)
        self.coord_result_labels = {}
        for field, label in [("il", "İL"), ("ilce", "İLÇE"),
                              ("mahalle", "MAHALLE"), ("cadde", "CADDE")]:
            f = ttk.Frame(row_result)
            f.pack(side="left", fill="x", expand=True, padx=(0, 12))
            ttk.Label(f, text=label, font=("Segoe UI", 9),
                      foreground=COLORS["text_dim"]).pack(anchor="w")
            lbl = tk.Label(f, text="—", bg=COLORS["panel"], fg=COLORS["text"],
                           font=("Segoe UI", 10), anchor="w", padx=8, pady=4)
            lbl.pack(fill="x", pady=(2, 0))
            self.coord_result_labels[field] = lbl

        row_copy = ttk.Frame(tab)
        row_copy.pack(fill="x", padx=16, pady=(4, 8))
        self.coord_copy_btn = tk.Button(row_copy, text="Manuel Giriş'e Kopyala",
                                         bg=COLORS["panel"], fg=COLORS["text"],
                                         font=("Segoe UI", 10), bd=0, padx=16, pady=4,
                                         cursor="hand2", state="disabled",
                                         command=self._on_coord_copy)
        self.coord_copy_btn.pack(side="left")
        self._coord_result = {}

    def _on_coord_paste(self):
        """Parse Google Maps coordinate string and fill lat/lon fields."""
        text = self.coord_paste.get().strip()
        # Accept formats: "41.080, 28.997" or "41.080 28.997"
        parts = re.split(r'[,\s]+', text)
        parts = [p.strip() for p in parts if p.strip()]
        if len(parts) >= 2:
            self.coord_lat.delete(0, "end")
            self.coord_lat.insert(0, parts[0])
            self.coord_lon.delete(0, "end")
            self.coord_lon.insert(0, parts[1])
            self._log(f"Koordinat uygulandı: {parts[0]}, {parts[1]}", "info")
        else:
            self._log("Geçersiz format. Örnek: 41.080130, 28.997926", "error")

    def _on_coord_search(self):
        lat_str = self.coord_lat.get()
        lon_str = self.coord_lon.get()
        coords = CoordinateResolver.validate_coords(lat_str, lon_str)
        if coords is None:
            self._log("Geçersiz koordinat değerleri", "error")
            return
        self.coord_search_btn.config(state="disabled", text="Aranıyor...")
        self._log(f"Koordinat aranıyor: {coords[0]}, {coords[1]}", "info")
        def do_search():
            result = CoordinateResolver.reverse_geocode(coords[0], coords[1])
            self.after(0, lambda: self._on_coord_result(result))
        threading.Thread(target=do_search, daemon=True).start()

    def _on_coord_result(self, result: dict):
        self.coord_search_btn.config(state="normal", text="Ara")
        self._coord_result = result
        has_data = False
        for field in ("il", "ilce", "mahalle", "cadde"):
            val = result.get(field, "")
            self.coord_result_labels[field].config(text=val if val else "—")
            if val:
                has_data = True
        if has_data:
            self.coord_copy_btn.config(state="normal")
            self._log(f"Adres bulundu: {result.get('il', '')} / {result.get('ilce', '')} / {result.get('mahalle', '')}", "success")
        else:
            self.coord_copy_btn.config(state="disabled")
            self._log("Koordinat için adres bulunamadı", "error")

    def _on_coord_copy(self):
        if not self._coord_result:
            return
        il_name = self._coord_result.get("il", "").upper()
        best_il = None
        best_score = 0
        for name in IL_MAP:
            score = difflib.SequenceMatcher(
                None, FuzzyMatcher.normalize(il_name), FuzzyMatcher.normalize(name)
            ).ratio()
            if score > best_score:
                best_score = score
                best_il = name
        if best_il and best_score >= 0.6:
            # Set autofill target so cascading dropdowns auto-select
            self._autofill_target = {
                "ilce": self._coord_result.get("ilce", ""),
                "mahalle": self._coord_result.get("mahalle", ""),
                "cadde": self._coord_result.get("cadde", ""),
            }
            self.notebook.select(0)
            idx = IL_NAMES.index(best_il) if best_il in IL_NAMES else -1
            if idx >= 0:
                self.cb_il.current(idx)
                self._on_il_selected()
                self._log(f"Koordinat sonucu aktarılıyor: {best_il} / {self._coord_result.get('ilce', '')} / {self._coord_result.get('mahalle', '')}", "info")
        else:
            self._log(f"İl eşleştirilemedi: {il_name}", "error")


# --- Entry Point ---

if __name__ == "__main__":
    app = BBKApp()
    app.mainloop()
