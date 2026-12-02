import argparse, base64, hashlib, os, re, sqlite3, sys
import xml.sax
from xml.sax.handler import ContentHandler

WORK_DIR = os.path.abspath(".")
DB_PATH = os.path.join(WORK_DIR, "messages.db")
MEDIA_DIR = os.path.join(WORK_DIR, "media")

EXT_MAP = {
    "image/jpeg": ".jpg", "image/jpg": ".jpg", "image/png": ".png",
    "image/gif": ".gif", "image/webp": ".webp", "video/mp4": ".mp4",
    "video/3gpp": ".3gp", "audio/amr": ".amr", "audio/mpeg": ".mp3",
    "application/pdf": ".pdf"
}

def norm_addr(raw):
    digits = re.sub(r"\D", "", raw or "")
    if len(digits) == 11 and digits.startswith("1"):
        return "+" + digits
    if len(digits) == 10:
        return "+1" + digits
    return (raw or "").strip()

def owner_from_rcs(tk):
    if "@rcs.google.com" not in (tk or ""):
        return ""
    local = tk.split("@")[0].upper()
    try:
        dec = base64.b32decode(local + "=" * ((8 - len(local) % 8) % 8)).decode("utf-8", "replace")
        parts = [p for p in dec.split("\x1f") if p]
        if parts:
            return norm_addr(parts[0])
    except Exception:
        pass
    return ""


class ResilientSMSHandler(ContentHandler):
    def __init__(self, conn, media_dir=MEDIA_DIR):
        super().__init__()
        self.conn = conn
        self.cur = conn.cursor()
        self.media_dir = media_dir
        self.in_mms = False
        self.mms = {}
        self.parts = []
        self.addrs = []
        self.rcs_addrs = {}
        self.count = 0
        self.inserted = 0
        self.backfilled = 0

    def startElement(self, name, attrs):
        if name == "sms":
            addr = norm_addr(attrs.get("address", ""))
            contact = attrs.get("contact_name", "")
            ts = int(attrs.get("date", 0) or 0)
            mtype = int(attrs.get("type", 1) or 1)
            body = attrs.get("body", "")
            self._insert_msg(addr, contact, ts, mtype, body, [])
        elif name == "mms":
            self.in_mms = True
            self.mms = {
                "addr": norm_addr(attrs.get("address", "")),
                "contact": attrs.get("contact_name", ""),
                "ts": int(attrs.get("date", 0) or 0),
                "msg_box": int(attrs.get("msg_box", 1) or 1),
                "parts": [],
                "addrs": []
            }
        elif name == "part" and self.in_mms:
            ct = (attrs.get("ct", "") or "").split(";")[0].strip().lower()
            text = attrs.get("text", "")
            data = attrs.get("data", "")
            if ct == "text/plain" and text:
                self.mms["parts"].append(("text", text))
            elif data:
                raw_bytes = base64.b64decode(data)
                digest = hashlib.sha1(raw_bytes).hexdigest()[:16]
                ext = EXT_MAP.get(ct, ".bin")
                prefix = digest[:2]
                sub_dir = os.path.join(self.media_dir, prefix)
                os.makedirs(sub_dir, exist_ok=True)
                fname = f"{prefix}/{digest}{ext}"
                fpath = os.path.join(self.media_dir, fname)
                if not os.path.exists(fpath):
                    with open(fpath, "wb") as f:
                        f.write(raw_bytes)
                self.mms["parts"].append(("media", f"{ct}|{fname}"))
        elif name == "addr" and self.in_mms:
            a = norm_addr(attrs.get("address", ""))
            t = attrs.get("type", "")
            if a and a != "insert-address-token" and "UNKNOWN_SENDER" not in a:
                self.mms["addrs"].append((a, t))

    def endElement(self, name):
        if name == "mms" and self.in_mms:
            texts = [v for k, v in self.mms["parts"] if k == "text"]
            medias = [v for k, v in self.mms["parts"] if k == "media"]
            thread_key = self.mms["addr"]
            if not thread_key and self.mms["addrs"]:
                thread_key = ",".join(sorted({a for a, _ in self.mms["addrs"]}))
            if thread_key and "@rcs.google.com" in thread_key and self.mms["addrs"]:
                s = self.rcs_addrs.setdefault(thread_key, set())
                for a, _ in self.mms["addrs"]:
                    s.add(a)
            self._insert_msg(
                thread_key or "unknown",
                self.mms["contact"],
                self.mms["ts"],
                self.mms["msg_box"],
                "\n".join(texts),
                medias
            )
            self.in_mms = False

    def _insert_msg(self, thread_key, contact, ts, direction, body, medias):
        media_str = ";".join(medias)
        self.cur.execute(
            "INSERT OR IGNORE INTO messages(thread_key, contact, ts, direction, body, media) VALUES (?,?,?,?,?,?)",
            (thread_key, contact, ts, direction, body, media_str)
        )
        if self.cur.rowcount > 0:
            self.inserted += 1
        elif media_str:
            self.cur.execute(
                """UPDATE messages
                   SET media = ?
                   WHERE thread_key = ? AND ts = ? AND direction = ? AND body = ?
                     AND (media IS NULL OR media = '')""",
                (media_str, thread_key, ts, direction, body)
            )
            if self.cur.rowcount > 0:
                self.backfilled += 1
        self.count += 1
        if self.count % 25000 == 0:
            self.conn.commit()
            print(f"  Processed {self.count:,} records (inserted {self.inserted:,}, media backfilled {self.backfilled:,})...", flush=True)

def init_db(db_path=DB_PATH):
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        thread_key TEXT,
        contact TEXT,
        ts INTEGER,
        direction INTEGER,
        body TEXT,
        media TEXT,
        UNIQUE(thread_key, ts, direction, body)
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_thread_ts ON messages(thread_key, ts)")
    conn.execute("""CREATE TABLE IF NOT EXISTS thread_meta (
        thread_key TEXT PRIMARY KEY,
        participants TEXT,
        display_name TEXT
    )""")
    return conn


def update_thread_meta(conn, rcs_addrs):
    if not rcs_addrs:
        return
    contacts = dict(
        conn.execute(
            "SELECT thread_key, MAX(contact) FROM messages "
            "WHERE contact != '' AND contact != '(Unknown)' GROUP BY thread_key"
        ).fetchall()
    )
    for tk, addrs in rcs_addrs.items():
        owner = owner_from_rcs(tk)
        others = sorted(a for a in addrs if a != owner) or sorted(addrs)
        names = [contacts.get(a, a) for a in others]
        disp = ", ".join(names[:3]) + (f" (+{len(names) - 3})" if len(names) > 3 else "") if names else tk
        conn.execute(
            "INSERT INTO thread_meta(thread_key, participants, display_name) VALUES (?,?,?) "
            "ON CONFLICT(thread_key) DO UPDATE SET participants=excluded.participants, display_name=excluded.display_name",
            (tk, ",".join(others), disp),
        )


def ingest_files(xml_paths, db_path=DB_PATH, media_dir=MEDIA_DIR):
    db_path = os.path.abspath(os.path.expanduser(db_path))
    media_dir = os.path.abspath(os.path.expanduser(media_dir))
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    os.makedirs(media_dir, exist_ok=True)
    conn = init_db(db_path)
    all_rcs_addrs = {}
    for xml_path in xml_paths:
        print(f"Ingesting {xml_path}...")
        handler = ResilientSMSHandler(conn, media_dir=media_dir)
        parser = xml.sax.make_parser()
        parser.setContentHandler(handler)
        try:
            parser.parse(xml_path)
            print(
                f"Finished cleanly: {handler.count:,} records "
                f"(inserted {handler.inserted:,}, media backfilled {handler.backfilled:,})."
            )
        except xml.sax.SAXParseException as e:
            print(
                f"Stopped at expected truncation ({e.getMessage()}). "
                f"Recovered {handler.count:,} complete records "
                f"(inserted {handler.inserted:,}, media backfilled {handler.backfilled:,})."
            )
        for tk, addrs in handler.rcs_addrs.items():
            all_rcs_addrs.setdefault(tk, set()).update(addrs)
        conn.commit()

    update_thread_meta(conn, all_rcs_addrs)

    conn.execute(
        "CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts "
        "USING fts5(body, contact, thread_key, content='messages', content_rowid='id')"
    )
    conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('rebuild')")
    conn.commit()
    conn.close()
    print("SQLite + FTS5 index ready:", db_path)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Ingest SMS Backup & Restore XML exports into a local SQLite + FTS5 archive.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""examples:
  python3 ingest.py sms-export.xml
  python3 ingest.py -d ~/mySMS sms-part1.xml sms-part2.xml
  python3 ingest.py --db /data/sms/messages.db --media /data/sms/media export.xml""",
    )
    parser.add_argument("xml_files", nargs="+", help="One or more SMS Backup & Restore XML files")
    parser.add_argument("-d", "--dir", dest="work_dir", default=".", help="Archive directory (default: current directory)")
    parser.add_argument("--db", dest="db_path", help="SQLite database path (default: <dir>/messages.db)")
    parser.add_argument("--media", dest="media_dir", help="Media directory path (default: <dir>/media or <db_dir>/media)")

    raw_args = sys.argv[1:] if argv is None else argv
    if not raw_args:
        parser.print_help()
        sys.exit(1)

    args = parser.parse_args(raw_args)

    work_dir = os.path.abspath(os.path.expanduser(args.work_dir))
    db_path = os.path.abspath(os.path.expanduser(args.db_path)) if args.db_path else os.path.join(work_dir, "messages.db")
    if args.media_dir:
        media_dir = os.path.abspath(os.path.expanduser(args.media_dir))
    elif args.db_path:
        media_dir = os.path.join(os.path.dirname(db_path), "media")
    else:
        media_dir = os.path.join(work_dir, "media")

    ingest_files(args.xml_files, db_path=db_path, media_dir=media_dir)


if __name__ == "__main__":
    main()

