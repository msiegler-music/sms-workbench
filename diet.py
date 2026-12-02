import argparse
import base64
import io
import os
import shutil
import subprocess
import sys
import tempfile
import time
import xml.sax
from datetime import datetime
from xml.sax.handler import ContentHandler
from xml.sax.saxutils import XMLGenerator
from xml.sax.xmlreader import AttributesImpl

try:
    from PIL import Image as _PILImage
except ImportError:
    _PILImage = None


def resample_image(raw_bytes, max_px=None, quality=80):
    if _PILImage is not None:
        img = _PILImage.open(io.BytesIO(raw_bytes))
        if img.mode not in ("RGB", "L"):
            img = img.convert("RGB")
        if max_px and max(img.size) > max_px:
            img.thumbnail((max_px, max_px), _PILImage.Resampling.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=quality, optimize=True)
        return buf.getvalue()
    if shutil.which("sips"):
        with tempfile.TemporaryDirectory() as tmp:
            in_p = os.path.join(tmp, "in.img")
            out_p = os.path.join(tmp, "out.jpg")
            with open(in_p, "wb") as f:
                f.write(raw_bytes)
            cmd = ["sips", "-s", "format", "jpeg", "-s", "formatOptions", str(quality)]
            if max_px:
                cmd.extend(["-Z", str(max_px)])
            cmd.extend([in_p, "--out", out_p])
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
            with open(out_p, "rb") as f:
                return f.read()
    return raw_bytes


def fmt_mb(n):
    return f"{n / (1024 * 1024):,.1f}MB"


def fmt_eta(secs):
    if secs < 0 or secs > 86400:
        return "--:--"
    m, s = divmod(int(secs), 60)
    h, m = divmod(m, 60)
    return f"{h:d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


class ProgressReader:
    def __init__(self, f, total_bytes, on_progress):
        self.f = f
        self.total_bytes = total_bytes
        self.bytes_read = 0
        self.on_progress = on_progress
        self.last_t = time.monotonic()

    def read(self, size=-1):
        chunk = self.f.read(size)
        if chunk:
            self.bytes_read += len(chunk)
            now = time.monotonic()
            if now - self.last_t >= 0.5:
                self.last_t = now
                self.on_progress(self.bytes_read)
        return chunk

    def close(self):
        self.f.close()


def parse_date_ms(date_str):
    dt = datetime.strptime(date_str.strip(), "%m/%d/%Y")
    return int(dt.timestamp() * 1000)


class DietHandler(ContentHandler):
    def __init__(self, out_file, min_msg_ts=None, min_media_ts=None, max_media_bytes=None, max_video_bytes=None, drop_videos=False, img_max_px=None, img_quality=None, img_min_bytes=512 * 1024):
        super().__init__()
        self.gen = XMLGenerator(out_file, encoding="utf-8")
        self.min_msg_ts = min_msg_ts
        self.min_media_ts = min_media_ts
        self.max_media_bytes = max_media_bytes
        self.max_video_bytes = max_video_bytes
        self.drop_videos = drop_videos
        self.img_max_px = img_max_px
        self.img_quality = img_quality
        self.img_min_bytes = img_min_bytes

        self.skip_depth = 0
        self.in_mms = False
        self.mms_ts = 0
        self.skip_part = False

        self.sms_kept = 0
        self.sms_dropped = 0
        self.mms_kept = 0
        self.mms_dropped = 0
        self.media_kept = 0
        self.media_dropped = 0
        self.media_resampled = 0
        self.resample_saved = 0

    def startDocument(self):
        self.gen.startDocument()

    def endDocument(self):
        self.gen.endDocument()

    def startElement(self, name, attrs):
        if self.skip_depth > 0:
            self.skip_depth += 1
            return

        if name == "sms":
            ts = int(attrs.get("date", 0) or 0)
            if self.min_msg_ts is not None and ts < self.min_msg_ts:
                self.sms_dropped += 1
                self.skip_depth = 1
                return
            self.sms_kept += 1
        elif name == "mms":
            ts = int(attrs.get("date", 0) or 0)
            if self.min_msg_ts is not None and ts < self.min_msg_ts:
                self.mms_dropped += 1
                self.skip_depth = 1
                return
            self.in_mms = True
            self.mms_ts = ts
            self.mms_kept += 1
        elif name == "part" and self.in_mms:
            data = attrs.get("data", "")
            if data:
                ct = (attrs.get("ct", "") or "").lower()
                est_bytes = (len(data) * 3) // 4
                drop_media = False
                if self.min_media_ts is not None and self.mms_ts < self.min_media_ts:
                    drop_media = True
                elif self.drop_videos and ct.startswith("video/"):
                    drop_media = True
                elif self.max_video_bytes is not None and ct.startswith("video/") and est_bytes > self.max_video_bytes:
                    drop_media = True
                elif self.max_media_bytes is not None and est_bytes > self.max_media_bytes:
                    drop_media = True
                if drop_media:
                    self.media_dropped += 1
                    self.skip_depth = 1
                    return
                if (self.img_max_px or self.img_quality is not None) and ct.startswith("image/"):
                    raw = base64.b64decode(data)
                    if len(raw) > self.img_min_bytes:
                        try:
                            new_raw = resample_image(raw, max_px=self.img_max_px, quality=self.img_quality or 80)
                            if len(new_raw) < len(raw):
                                self.media_resampled += 1
                                self.resample_saved += len(raw) - len(new_raw)
                                d = dict(attrs.items())
                                d["ct"] = "image/jpeg"
                                d["data"] = base64.b64encode(new_raw).decode("ascii")
                                attrs = AttributesImpl(d)
                        except Exception:
                            pass
                self.media_kept += 1

        self.gen.startElement(name, attrs)

    def endElement(self, name):
        if self.skip_depth > 0:
            self.skip_depth -= 1
            return
        if name == "mms":
            self.in_mms = False
        self.gen.endElement(name)

    def characters(self, content):
        if self.skip_depth == 0:
            self.gen.characters(content)


def diet_xml(input_xml, output_xml, min_msg_ts=None, min_media_ts=None, max_media_bytes=None, max_video_bytes=None, drop_videos=False, img_max_px=None, img_quality=None, img_min_bytes=512 * 1024):
    input_xml = os.path.abspath(os.path.expanduser(input_xml))
    output_xml = os.path.abspath(os.path.expanduser(output_xml))
    os.makedirs(os.path.dirname(output_xml) or ".", exist_ok=True)
    total_bytes = os.path.getsize(input_xml)
    t0 = time.monotonic()

    with open(output_xml, "wb") as out_f, open(input_xml, "rb") as in_f:
        handler = DietHandler(
            out_f,
            min_msg_ts=min_msg_ts,
            min_media_ts=min_media_ts,
            max_media_bytes=max_media_bytes,
            max_video_bytes=max_video_bytes,
            drop_videos=drop_videos,
            img_max_px=img_max_px,
            img_quality=img_quality,
            img_min_bytes=img_min_bytes,
        )

        def report(bytes_read):
            elapsed = max(0.001, time.monotonic() - t0)
            pct = (bytes_read / total_bytes * 100) if total_bytes else 100.0
            rate = bytes_read / elapsed
            eta = (total_bytes - bytes_read) / rate if rate > 0 else -1
            msg = (
                f"\r[{pct:5.1f}%] {fmt_mb(bytes_read)}/{fmt_mb(total_bytes)} "
                f"-> out {fmt_mb(out_f.tell())} | "
                f"{rate / (1024 * 1024):.1f} MB/s | ETA {fmt_eta(eta)} | "
                f"sms {handler.sms_kept:,}/{handler.sms_dropped:,} "
                f"mms {handler.mms_kept:,}/{handler.mms_dropped:,} "
                f"media {handler.media_kept:,}/{handler.media_dropped:,}"
            )
            sys.stderr.write(msg)
            sys.stderr.flush()

        reader = ProgressReader(in_f, total_bytes, report)
        parser = xml.sax.make_parser()
        parser.setContentHandler(handler)
        try:
            parser.parse(reader)
        except xml.sax.SAXParseException as e:
            sys.stderr.write("\n")
            print(f"Stopped at expected truncation ({e.getMessage()}); closing output XML cleanly.")
            out_f.write(b"\n</smses>\n")
        else:
            report(total_bytes)
            sys.stderr.write("\n")

    print(
        f"Wrote {output_xml} ({fmt_mb(os.path.getsize(output_xml))})\n"
        f"  SMS: {handler.sms_kept:,} kept, {handler.sms_dropped:,} dropped\n"
        f"  MMS: {handler.mms_kept:,} kept, {handler.mms_dropped:,} dropped\n"
        f"  Attachments: {handler.media_kept:,} kept, {handler.media_dropped:,} dropped"
        + (f" ({handler.media_resampled:,} resampled, saved {fmt_mb(handler.resample_saved)})" if handler.media_resampled else "")
    )


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Stream-filter an SMS Backup & Restore XML export by message date, attachment date, and attachment size.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""examples:
  python3 diet.py --min-msg-date 01/01/2023 --min-media-date 01/01/2025 --max-media-mb 50 sms.xml slim.xml
  python3 diet.py --img-max-px 1600 --img-quality 80 sms.xml slim.xml""",
    )
    parser.add_argument("--min-msg-date", help="Earliest message date to keep (MM/DD/YYYY)")
    parser.add_argument("--min-media-date", help="Earliest attachment date to keep (MM/DD/YYYY)")
    parser.add_argument("--max-media-mb", type=int, help="Largest attachment size to keep in MB (integer, e.g. 50)")
    parser.add_argument("--max-video-mb", type=int, help="Largest video size to keep in MB (integer, e.g. 1)")
    parser.add_argument("--drop-videos", action="store_true", help="Drop all video/* attachments")
    parser.add_argument("--img-max-px", type=int, help="Downscale images above --img-min-kb to this max dimension in px (e.g. 1600)")
    parser.add_argument("--img-quality", type=int, help="JPEG quality (1-100) for resampled images (e.g. 80)")
    parser.add_argument("--img-min-kb", type=int, default=512, help="Minimum image size in KB to resample (default: 512)")
    parser.add_argument("input_xml", help="Input SMS Backup & Restore XML file")
    parser.add_argument("output_xml", help="Output filtered XML file")

    raw_args = sys.argv[1:] if argv is None else argv
    if not raw_args:
        parser.print_help()
        sys.exit(1)

    args = parser.parse_args(raw_args)
    min_msg_ts = parse_date_ms(args.min_msg_date) if args.min_msg_date else None
    min_media_ts = parse_date_ms(args.min_media_date) if args.min_media_date else None
    max_media_bytes = args.max_media_mb * 1024 * 1024 if args.max_media_mb is not None else None
    max_video_bytes = args.max_video_mb * 1024 * 1024 if args.max_video_mb is not None else None

    diet_xml(
        args.input_xml,
        args.output_xml,
        min_msg_ts=min_msg_ts,
        min_media_ts=min_media_ts,
        max_media_bytes=max_media_bytes,
        max_video_bytes=max_video_bytes,
        drop_videos=args.drop_videos,
        img_max_px=args.img_max_px,
        img_quality=args.img_quality,
        img_min_bytes=args.img_min_kb * 1024,
    )


if __name__ == "__main__":
    main()
