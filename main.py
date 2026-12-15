import html
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import requests
from bs4 import BeautifulSoup
import xml.etree.ElementTree as ET

# ================= 設定區 =================
BASE_URL = "https://cis.ncu.edu.tw"
ENTRY_URL = "https://cis.ncu.edu.tw/Course/main/query/byClass"
OUT_JSON = "courses_processed.json"
OUT_XML = "courses_backup.xml"  # XML 備份檔名
MAX_WORKERS = 20  # 多線程併發數

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept-Language": "zh-TW,zh;q=0.9",
    "Connection": "keep-alive"
}

# 建立全域 Session 與 HTTPAdapter 連線池 ( Keep-Alive / TCP 連線複用 )
session = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=MAX_WORKERS, pool_maxsize=MAX_WORKERS, max_retries=3)
session.mount("https://", adapter)
session.mount("http://", adapter)
session.headers.update(HEADERS)

# ================= 對照表 =================
PERIODS = ['1', '2', '3', '4', 'Z', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D']
PERIOD_MAP = {p: i for i, p in enumerate(PERIODS)}
DAYS_LIST = ['日', '一', '二', '三', '四', '五', '六']
DAY_MAP_FOR_PARSER = {'一':0, '二':1, '三':2, '四':3, '五':4, '六':5, '日':6}

def clean_html_text(raw_html):
    """去除 HTML 標籤並解碼 HTML 轉義字元 (比 BeautifulSoup 子節點解析快數十倍)"""
    if not raw_html:
        return ""
    text = re.sub(r'<[^>]+>', '', raw_html)
    return html.unescape(text).strip()

# ================= 第一階段：目錄解析 =================
def get_all_class_links():
    print("1. 正在取得系所班級目錄...")
    try:
        r = session.get(ENTRY_URL, timeout=15)
        soup = BeautifulSoup(r.content, "html.parser")
        links = []
        dept_uls = soup.find_all("ul", id=re.compile(r"^dept"))
        
        for ul in dept_uls:
            parent_li = ul.find_parent("li")
            if not parent_li: continue
            dept_link = parent_li.find("a")
            if not dept_link: continue
            
            dept_name = re.sub(r'\(\d+\)$', '', dept_link.get_text(strip=True))
            
            class_anchors = ul.find_all("a", href=True)
            for a in class_anchors:
                href = a['href']
                grade_name = re.sub(r'\s*\(\d+\)$', '', a.get_text(strip=True))
                
                if "openUnion" in href:
                    full_url = BASE_URL + href if href.startswith("/") else href
                    if "show=table" not in full_url: full_url += "&show=table"
                    links.append({ "dept": dept_name, "grade": grade_name, "url": full_url })
        print(f"   共找到 {len(links)} 個班級連結。")
        return links
    except Exception as e:
        print(f"目錄取得失敗: {e}")
        return []

# ================= 第二階段：爬蟲 =================
def scrape_table_page(target):
    try:
        r = session.get(target['url'], timeout=20)
        if r.status_code != 200: return []
        soup = BeautifulSoup(r.content, "html.parser")
        table = soup.find("table", class_="t4")
        if not table: return []

        rows = []
        for tr in table.find_all("tr"):
            tds = tr.find_all("td")
            if len(tds) < 18: continue
            try:
                serial = tds[1].get_text(strip=True)
                if not serial.isdigit(): continue

                course_code = tds[2].get_text(strip=True)
                raw_name = tds[4].decode_contents()
                name = clean_html_text(raw_name.split('<br')[0])
                teacher = tds[5].get_text(strip=True)
                required = tds[6].get_text(strip=True)
                credits = tds[7].get_text(strip=True)
                
                time_parts = []
                for i, day_idx in enumerate(range(10, 17)):
                    txt = tds[day_idx].get_text(" ", strip=True)
                    if txt: time_parts.append(f"{DAYS_LIST[i]}{txt.replace(' ', '/')}")
                full_time = " ".join(time_parts)

                c_html = tds[17].decode_contents()
                c_clean = re.sub(r'<br\s*/?>', ' | ', c_html)
                c_text = clean_html_text(c_clean).replace("分發條件", "").strip()
                if c_text.startswith('|'): c_text = c_text[1:].strip()

                rows.append({
                    "課程編號": serial,
                    "課程代碼": course_code,
                    "課程名稱": name,
                    "授課教師": teacher,
                    "學分": credits,
                    "必選修": required,
                    "上課時間/教室": full_time,
                    "分發條件": c_text,
                    "url": f"https://cis.ncu.edu.tw/Course/main/support/courseDetail.html?crs={serial}",
                    "dept_name": target['dept'],
                    "class_name": target['grade']
                })
            except Exception:
                continue
        return rows
    except Exception:
        return []

# ================= 第三階段：Parser =================
def parse_time_string(time_str):
    if not time_str or str(time_str).strip() == "未定": return []
    clean_str = re.sub(r'[\(\[].*?[\)\]]', '', str(time_str))
    clean_str = re.sub(r'\/[^\s,]+', '', clean_str)
    blocks = []
    matches = re.finditer(r'([一二三四五六日])\s*([0-9A-Z,\-~]+)', clean_str)
    for match in matches:
        day_idx = DAY_MAP_FOR_PARSER.get(match.group(1))
        if day_idx is None: continue
        indices = []
        for part in match.group(2).split(','):
            part = part.strip()
            if '-' in part or '~' in part:
                b = re.split(r'[-~]', part)
                if len(b)>=2 and b[0] in PERIOD_MAP and b[1] in PERIOD_MAP:
                    s,e = PERIOD_MAP[b[0]], PERIOD_MAP[b[1]]
                    for k in range(min(s,e), max(s,e)+1): indices.append(k)
            else:
                for c in part:
                    if c in PERIOD_MAP: indices.append(PERIOD_MAP[c])
        indices = sorted(list(set(indices)))
        if indices:
            s = p = indices[0]
            for i in range(1, len(indices)):
                if indices[i] == p+1: p = indices[i]
                else:
                    blocks.append({'day': day_idx, 'start': s, 'end': p})
                    s = p = indices[i]
            blocks.append({'day': day_idx, 'start': s, 'end': p})
    return blocks

def parse_criteria_text(text):
    if not text or str(text).strip() in ("無", "None", ""): return []
    rules = []
    groups = re.split(r'\s*[|｜]\s*', str(text).strip())
    for g in groups:
        if not g.strip(): continue
        pri = 1
        m = re.match(r'^[\(\[\{]?(\d+)[\)\]\}]?\s*[:：.]?\s*(.*)', g.strip())
        content = g.strip()
        if m:
            pri = int(m.group(1))
            content = m.group(2)
        
        r_obj = {}
        for cond in re.split(r'[。；;]\s*', content):
            if ':' not in cond and '：' not in cond: continue
            sep = ':' if ':' in cond else '：'
            k, v = cond.split(sep, 1)
            k, v = k.strip(), v.strip()
            
            fk = 'other'
            if '系' in k or '院' in k: fk='dept'  
            elif '年' in k: fk='grade'
            elif '班' in k: fk='class'
            elif '學號' in k: fk='parity'
            elif '身' in k: fk='identity'
            elif '學制' in k: fk='system'
            elif '指定' in k or '先修' in k: fk='prerequisite'
            elif '人數' in k or '上限' in k: fk='limit'
            
            mode = 'exclude' if ('限非' in v or ('非' in v and fk!='identity')) else 'include'
            val_clean = re.sub(r'限非|非|限', '', v)
            vals = [x.strip() for x in re.split(r'[、,，/或]', val_clean) if x.strip()]
            
            if fk=='grade': vals = [{'一年級':'1','二年級':'2','三年級':'3','四年級':'4'}.get(x,x) for x in vals]
            if fk=='parity':
                r_obj[fk] = {'mode':'include', 'value': 'odd' if '單' in v else ('even' if '雙' in v else 'all')}
                continue
            r_obj[fk] = {'mode': mode, 'values': vals}
        rules.append({'priority': pri, 'rules': r_obj})
    return rules

def normalize_serial(serial):
    """Match HTML serials with leading zeroes to XML numeric serials."""
    if serial is None:
        return None
    serial = str(serial).strip()
    if re.fullmatch(r"[0-9]+", serial):
        return serial.lstrip("0") or "0"
    return serial


def parse_xml_enrollment(course):
    counts = {}
    for name, attr in (("limit_cnt", "limitCnt"), ("admit_cnt", "admitCnt"), ("wait_cnt", "waitCnt")):
        value = course.attrib.get(attr, "")
        counts[name] = int(value) if re.fullmatch(r"[0-9]+", value) else None
    password = course.attrib.get("passwordCard")
    return {
        **counts,
        "password_card": password if password in ("NONE", "OPTIONAL", "ALL") else None,
        "enrollment_data_available": all(value is not None for value in counts.values()),
    }


def fetch_single_xml(dept_id):
    xml_url = f"{BASE_URL}/Course/main/support/course.xml?id={dept_id}"
    res = {}
    raw_nodes = []
    try:
        rx = session.get(xml_url, timeout=10)
        if rx.status_code == 200:
            root = ET.fromstring(rx.content)
            for c in root:
                raw_nodes.append(c)
                s_no = normalize_serial(c.attrib.get('SerialNo'))
                if s_no:
                    res[s_no] = parse_xml_enrollment(c)
    except Exception:
        pass
    return res, raw_nodes

def fetch_all_xml_course_data():
    print("1.5 正在從 course.xml 並行抓取即時人數與密碼卡資料，並建立 XML 備份...")
    xml_map = {}
    all_raw_nodes = []
    try:
        url = "https://cis.ncu.edu.tw/Course/main/query/byUnion"
        r = session.get(url, timeout=15)
        soup = BeautifulSoup(r.content, "html.parser")
        dept_anchors = soup.find_all("a", href=re.compile(r"dept="))
        dept_ids = set()
        for a in dept_anchors:
            m = re.search(r"dept=([^\"&]+)", a['href'])
            if m:
                dept_ids.add(m.group(1))
        
        print(f"   找到 {len(dept_ids)} 個系所 XML 標籤，使用 {MAX_WORKERS} 線程平行抓取數據...")
        
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [executor.submit(fetch_single_xml, d_id) for d_id in dept_ids]
            for future in as_completed(futures):
                res, raw_nodes = future.result()
                xml_map.update(res)
                all_raw_nodes.extend(raw_nodes)

        # 建立彙整後的完整 XML 樹並去重備份
        root_backup = ET.Element("Courses", attrib={"last_update": time.strftime("%Y-%m-%d %H:%M:%S")})
        seen_serials = set()
        for node in all_raw_nodes:
            s_no = normalize_serial(node.attrib.get('SerialNo'))
            if s_no and s_no not in seen_serials:
                seen_serials.add(s_no)
                root_backup.append(node)
            elif not s_no:
                root_backup.append(node)
        
        ET.indent(root_backup, space="  ")
        tree = ET.ElementTree(root_backup)
        tree.write(OUT_XML, encoding="utf-8", xml_declaration=True)

        print(f"   共取得 {len(xml_map)} 門課程的 XML 人數數據，並已儲存完整 XML 至 {OUT_XML}。")
    except Exception as e:
        print(f"   XML 數據抓取/備份異常: {e}")
    return xml_map

def main():
    start_time = time.time()
    links = get_all_class_links()
    if not links:
        raise RuntimeError('No course directory links were retrieved; refusing to use stale catalog data.')
    
    all_data = []
    total = len(links)
    print(f"2. 開始平行爬取 {total} 個頁面 (多線程 MAX_WORKERS={MAX_WORKERS})...")
    
    completed = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        results = executor.map(scrape_table_page, links)
        for res in results:
            all_data.extend(res)
            completed += 1
            if completed % 50 == 0 or completed == total:
                print(f"   進度 {completed}/{total}...")
        
    xml_map = fetch_all_xml_course_data()

    print("3. 資料處理與去重 (保留來源與即時數據資訊)...")
    unique_map = {}
    
    for r in all_data:
        key = r['課程編號']
        
        source_info = {
            "dept": r['dept_name'],
            "class": r['class_name']
        }

        xml_info = xml_map.get(normalize_serial(key), {
            "limit_cnt": None, "admit_cnt": None, "wait_cnt": None, "password_card": None,
            "enrollment_data_available": False,
        })
        r['limit_cnt'] = xml_info['limit_cnt']
        r['admit_cnt'] = xml_info['admit_cnt']
        r['wait_cnt'] = xml_info['wait_cnt']
        r['password_card'] = xml_info['password_card']
        r['enrollment_data_available'] = xml_info.get('enrollment_data_available', False)

        if key not in unique_map:
            r['sources'] = [source_info]
            unique_map[key] = r
        else:
            unique_map[key]['sources'].append(source_info)
            
            if "通識" in r['dept_name'] and "通識" not in unique_map[key]['dept_name']:
                existing_sources = unique_map[key]['sources']
                unique_map[key] = r
                unique_map[key]['sources'] = existing_sources

    # Keep missing enrollment counts as None (JSON null), not pandas NaN.
    data = list(unique_map.values())
    for course in data:
        course["time_parsed"] = parse_time_string(course["上課時間/教室"])
        course["rules_parsed"] = parse_criteria_text(course["分發條件"])
        course["is_required"] = "必" in str(course["必選修"])
    
    output_data = {
        "last_update": time.strftime("%Y-%m-%d %H:%M:%S"),
        "courses": data
    }
    
    # Serialize strictly before touching the previous valid catalog.
    payload = json.dumps(output_data, ensure_ascii=False, indent=2, allow_nan=False)
    output_path = Path(OUT_JSON)
    temporary_path = output_path.with_suffix(output_path.suffix + ".tmp")
    try:
        temporary_path.write_text(payload, encoding="utf-8")
        temporary_path.replace(output_path)
    finally:
        if temporary_path.exists():
            temporary_path.unlink()
    
    elapsed = time.time() - start_time
    print(f"完成！總耗時: {elapsed:.2f} 秒，共處理 {len(data)} 門獨立課程。")

if __name__ == "__main__":
    main()
