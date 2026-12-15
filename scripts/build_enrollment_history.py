import argparse
import json
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SEMESTER_PATHS = {
    "1151": (
        ROOT / "1151" / "courses_processed.json",
        ROOT / "1151" / "enrollment_history.json",
    ),
    "1152": (
        ROOT / "courses_processed.json",
        ROOT / "1152" / "enrollment_history.json",
    ),
}


def git_output(*args):
    result = subprocess.run(
        ["git", *args],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def parse_count(value):
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def find_snapshot_commit(target_blob):
    commits = git_output(
        "log", "--format=%H", "--", "courses_processed.json"
    ).splitlines()
    for commit in commits:
        blob = git_output("rev-parse", f"{commit}:courses_processed.json")
        if blob == target_blob:
            return commit
    raise RuntimeError(
        "Could not find the course-data snapshot in Git history."
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("semester", choices=SEMESTER_PATHS, nargs="?", default="1151")
    semester = parser.parse_args().semester
    course_data_path, output_path = SEMESTER_PATHS[semester]

    if not course_data_path.is_file():
        raise FileNotFoundError(f"Missing course data: {course_data_path}")

    target_blob = git_output("hash-object", str(course_data_path))
    snapshot_commit = find_snapshot_commit(target_blob)
    commits = git_output(
        "log", "--format=%H", snapshot_commit, "--", "courses_processed.json"
    ).splitlines()

    target_data = json.loads(course_data_path.read_text(encoding="utf-8"))
    target_courses = target_data.get("courses")
    if not isinstance(target_courses, list):
        raise ValueError(f"Unexpected course data format in {course_data_path}")
    target_serials = {
        str(course["課程編號"])
        for course in target_courses
        if course.get("課程編號") is not None
    }

    observations = {serial: [] for serial in target_serials}
    seen_blobs = set()
    snapshot_count = 0
    skipped_invalid = 0
    skipped_without_counts = 0
    skipped_other_semester = 0

    for commit in reversed(commits):
        blob = git_output("rev-parse", f"{commit}:courses_processed.json")
        if blob in seen_blobs:
            continue
        seen_blobs.add(blob)

        raw_data = git_output("show", f"{commit}:courses_processed.json")
        try:
            data = json.loads(raw_data)
        except json.JSONDecodeError as error:
            skipped_invalid += 1
            print(
                f"Skipping invalid JSON at {commit[:10]}: {error}",
                file=sys.stderr,
            )
            continue

        if isinstance(data, dict):
            courses = data.get("courses")
            timestamp = data.get("last_update")
        elif isinstance(data, list):
            courses = data
            timestamp = None
        else:
            courses = None
            timestamp = None

        if not isinstance(courses, list):
            raise ValueError(f"Unexpected course data format at {commit[:10]}")

        if semester == "1152":
            snapshot_serials = {
                str(course["課程編號"])
                for course in courses
                if isinstance(course, dict) and course.get("課程編號") is not None
            }
            # Prior semesters share course IDs, so compare catalogs to avoid mixing their trends.
            union_count = len(target_serials | snapshot_serials)
            similarity = (
                len(target_serials & snapshot_serials) / union_count
                if union_count
                else 0
            )
            if similarity < 0.95:
                skipped_other_semester += 1
                continue

        snapshot_records = {}
        for course in courses:
            if not isinstance(course, dict) or course.get("課程編號") is None:
                continue
            serial = str(course["課程編號"])
            if serial not in target_serials:
                continue

            # Older crawler versions wrote zeroes for missing XML records.
            if course.get("enrollment_data_available") is False:
                continue
            if (
                course.get("enrollment_data_available") is not True
                and all(parse_count(course.get(key)) == 0 for key in ("limit_cnt", "admit_cnt", "wait_cnt"))
            ):
                continue
            admit_count = parse_count(course.get("admit_cnt"))
            wait_count = parse_count(course.get("wait_cnt"))
            if admit_count is None or wait_count is None:
                continue

            snapshot_records[serial] = {
                "admit_cnt": admit_count,
                "wait_cnt": wait_count,
                "commit": commit[:10],
            }

        if not snapshot_records:
            skipped_without_counts += 1
            continue
        if not isinstance(timestamp, str):
            raise ValueError(f"Missing last_update at {commit[:10]}")

        snapshot_count += 1
        for serial, record in snapshot_records.items():
            record["date"] = timestamp
            observations[serial].append(record)

    history = {}
    for serial, records in observations.items():
        if not records:
            continue

        records.sort(key=lambda record: record["date"])
        changes = [records[0]]
        for index, record in enumerate(records[1:], start=1):
            previous = records[index - 1]
            counts_changed = (
                record["admit_cnt"] != previous["admit_cnt"]
                or record["wait_cnt"] != previous["wait_cnt"]
            )
            is_latest_observation = index == len(records) - 1
            if counts_changed or is_latest_observation:
                if record["date"] != changes[-1]["date"] or counts_changed:
                    changes.append(record)
        history[serial] = changes

    all_records = [record for rows in history.values() for record in rows]
    if not all_records:
        raise RuntimeError("No enrollment counts were found in Git history.")

    output = {
        "source_commit": snapshot_commit[:10],
        "first_snapshot": min(record["date"] for record in all_records),
        "last_snapshot": max(record["date"] for record in all_records),
        "snapshot_count": snapshot_count,
        "skipped_invalid_snapshots": skipped_invalid,
        "snapshots_without_counts": skipped_without_counts,
        "skipped_other_semester_snapshots": skipped_other_semester,
        "courses": dict(sorted(history.items())),
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(output, ensure_ascii=False, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    print(
        f"Wrote {output_path.relative_to(ROOT)}: "
        f"{len(history)} courses, {snapshot_count} snapshots, "
        f"{skipped_invalid} invalid snapshots and "
        f"{skipped_without_counts} snapshots without counts, and "
        f"{skipped_other_semester} other-semester snapshots skipped."
    )


if __name__ == "__main__":
    main()
