import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]
SOURCE_XML = ROOT / "courses_backup.xml"
ARCHIVE_ROOT = ROOT / "1152" / "xml_history"
MAX_XML_AGE = timedelta(hours=12)


def archive_courses(source_xml: Path, archive_root: Path, snapshot_date: str) -> int:
    root = ET.parse(source_xml).getroot()
    if root.tag != "Courses":
        raise ValueError(f"Expected a Courses root element in {source_xml}")
    last_update = root.get("last_update")
    if not last_update:
        raise ValueError(f"Missing last_update on the Courses element in {source_xml}")
    updated_at = datetime.strptime(last_update, "%Y-%m-%d %H:%M:%S")
    age = datetime.now() - updated_at
    if age < timedelta(minutes=-5) or age > MAX_XML_AGE:
        raise ValueError(
            f"Course XML is stale or future-dated ({last_update}); "
            "refusing to create a dated snapshot."
        )

    courses = list(root)
    if not courses:
        raise ValueError(f"No course records found in {source_xml}")

    seen_serials = set()
    for course in courses:
        if course.tag != "Course":
            raise ValueError(f"Unexpected XML element: {course.tag}")

        serial = course.get("SerialNo", "")
        if not re.fullmatch(r"[0-9]+", serial):
            raise ValueError(f"Invalid course SerialNo: {serial!r}")
        if serial in seen_serials:
            raise ValueError(f"Duplicate course SerialNo: {serial}")
        seen_serials.add(serial)

    for course in courses:
        serial = course.attrib["SerialNo"]
        course_dir = archive_root / serial
        course_dir.mkdir(parents=True, exist_ok=True)
        output = course_dir / f"{snapshot_date}.xml"
        temporary_output = course_dir / f".{snapshot_date}.xml.tmp"
        temporary_output.write_bytes(
            ET.tostring(
                course,
                encoding="utf-8",
                xml_declaration=True,
            )
        )
        temporary_output.replace(output)

    return len(seen_serials)


def main() -> None:
    if not SOURCE_XML.is_file():
        raise FileNotFoundError(f"Missing course XML: {SOURCE_XML}")

    snapshot_date = datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    count = archive_courses(SOURCE_XML, ARCHIVE_ROOT, snapshot_date)
    print(
        f"Archived {count} courses for {snapshot_date} "
        f"under {ARCHIVE_ROOT.relative_to(ROOT)}."
    )


if __name__ == "__main__":
    main()
