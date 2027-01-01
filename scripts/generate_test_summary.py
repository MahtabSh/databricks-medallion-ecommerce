from pathlib import Path
import xml.etree.ElementTree as ET

report_dir = Path("reports")
report_dir.mkdir(exist_ok=True)

xml_path = report_dir / "test-results.xml"
summary_path = report_dir / "test-summary.md"

if not xml_path.exists():
    summary_path.write_text(
        "## Test Results\n\n"
        "No test report was generated. "
        "Check the previous workflow steps.\n",
        encoding="utf-8",
    )
else:
    root = ET.parse(xml_path).getroot()
    test_cases = root.findall(".//testcase")

    total = len(test_cases)
    passed = failed = errors = skipped = 0

    for test in test_cases:
        if test.find("error") is not None:
            errors += 1
        elif test.find("failure") is not None:
            failed += 1
        elif test.find("skipped") is not None:
            skipped += 1
        else:
            passed += 1

    success_rate = passed / total * 100 if total else 0

    summary = f"""## Automated Test Results

| Metric | Count |
|---|---:|
| Total | {total} |
| Passed | {passed} |
| Failed | {failed} |
| Errors | {errors} |
| Skipped | {skipped} |
| Pass rate | {success_rate:.1f}% |
"""

    summary_path.write_text(summary, encoding="utf-8")