"""
Tests for cka-ckad-cks-release-tracker.

Intent 1: Quickly see when the next change in exam release is to be expected.
Intent 2: Warn for changes in the topics.
Intent 3: Machine-readable output for downstream automation.
Intent 4: Low maintenance — detect failures, archive after 30 days.
"""

import importlib.util
import re
import sys
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

import pytest

# Import the script as a module despite the hyphens in the filename
_spec = importlib.util.spec_from_file_location(
    "tracker",
    Path(__file__).resolve().parent.parent / "cka-ckad-cks-release-tracker.py",
)
tracker = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tracker)

# Save reference before autouse fixture replaces it
_real_fetch_faq_versions = tracker.fetch_faq_versions


# --- Fixtures ---

SAMPLE_ENDOFLIFE = [
    {"cycle": "1.35", "releaseDate": "2025-12-17", "eol": "2027-02-28", "latest": "1.35.2"},
    {"cycle": "1.34", "releaseDate": "2025-08-27", "eol": "2026-10-27", "latest": "1.34.5"},
    {"cycle": "1.33", "releaseDate": "2025-04-23", "eol": "2026-06-28", "latest": "1.33.9"},
    {"cycle": "1.32", "releaseDate": "2024-12-11", "eol": "2026-02-28", "latest": "1.32.13"},
    {"cycle": "1.31", "releaseDate": "2024-08-13", "eol": "2025-10-28", "latest": "1.31.14"},
    {"cycle": "1.30", "releaseDate": "2024-04-17", "eol": "2025-06-28", "latest": "1.30.14"},
    {"cycle": "1.29", "releaseDate": "2023-12-13", "eol": "2025-02-28", "latest": "1.29.14"},
]

SAMPLE_SIG_README = """
| **v1.36.0 released**  | Branch Manager | Wednesday 22nd April 2026  | week 15  |
"""


def _switch(d, commit_count=1, last_updated=None, commit_dates=None, commit_shas=None):
    """Create a cert_switch_date return dict for testing."""
    lu = last_updated or d
    if commit_dates is None:
        if commit_count == 1:
            commit_dates = [d]
            commit_shas = ["aaa"]
        else:
            commit_dates = [lu, d]
            commit_shas = ["bbb", "aaa"]
    return {
        "switch_date": d,
        "last_updated": lu,
        "commit_count": commit_count,
        "filename": "test.pdf",
        "first_sha": commit_shas[-1],
        "latest_sha": commit_shas[0],
        "commit_dates": commit_dates,
        "commit_shas": commit_shas,
    }


@pytest.fixture(autouse=True)
def _no_faq_fetch():
    """Prevent FAQ HTTP calls in tests unless explicitly overridden."""
    with patch.object(tracker, "fetch_faq_versions", return_value=None):
        yield


# --- Intent 1: Output shows predictions ---

class TestIntent1Predictions:
    """Quickly see when the next change in exam release is to be expected."""

    def test_prediction_row_present(self):
        """Each cert table must contain at least one predicted (~) row."""
        rows = [
            ("1.36", date(2026, 4, 22), date(2026, 6, 30), True, True, True),
            ("1.35", date(2025, 12, 17), date(2026, 3, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 69, "Tue", date(2026, 3, 17))
        text = "\n".join(lines)
        assert "~2026-06-30" in text, "Missing predicted switch date"
        assert "~Tue" in text, "Missing predicted day-of-week"

    def test_overdue_column_appears_when_predicted_date_passed(self):
        """If a predicted switch date is in the past, show an Overdue column."""
        today = date(2026, 3, 17)
        rows = [
            ("1.35", date(2025, 12, 17), date(2026, 2, 24), True, False, True),
            ("1.34", date(2025, 8, 27), date(2025, 10, 30), True, False, False),
        ]
        lines = tracker.format_table("CKS", rows, 68, "Tue", today)
        text = "\n".join(lines)
        assert "Overdue" in text
        assert "~21" in text, "Expected ~21 days overdue"

    def test_no_overdue_column_when_not_needed(self):
        """Overdue column must not appear when all predicted dates are in the future."""
        today = date(2026, 3, 17)
        rows = [
            ("1.36", date(2026, 4, 22), date(2026, 6, 30), True, True, True),
            ("1.35", date(2025, 12, 17), date(2026, 3, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 69, "Tue", today)
        text = "\n".join(lines)
        assert "Overdue" not in text


# --- Intent 1: Output structure ---

class TestIntent1Structure:
    """Output is valid markdown that renders correctly."""

    def test_table_has_header_separator_and_data(self):
        rows = [
            ("1.35", date(2025, 12, 17), date(2026, 3, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 69, "Tue", date(2026, 3, 17))
        # Find table lines (starting with |)
        table_lines = [l for l in lines if l.startswith("|")]
        assert len(table_lines) >= 3, "Need header + separator + at least 1 data row"
        assert table_lines[1].startswith("|:"), "Second line must be alignment separator"

    def test_columns_present(self):
        rows = [
            ("1.35", date(2025, 12, 17), date(2026, 3, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 69, "Tue", date(2026, 3, 17))
        header = [l for l in lines if l.startswith("|")][0]
        assert "K8s GA" in header
        assert "CKA Switch" in header
        assert "Day" in header
        assert "Days" in header

    def test_legend_present(self):
        rows = [
            ("1.35", date(2025, 12, 17), date(2026, 3, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 69, "Tue", date(2026, 3, 17))
        text = "\n".join(lines)
        assert "~ Predicted:" in text

    def test_marker_on_switch_date(self):
        """Superscript marker appears next to the switch date with a space."""
        rows = [
            ("1.32", date(2024, 12, 11), date(2025, 2, 17), False, False, False),
        ]
        markers = {"1.32": "¹"}
        lines = tracker.format_table("CKA", rows, 69, "Tue", date(2026, 3, 17), markers)
        text = "\n".join(lines)
        assert "2025-02-17 ¹" in text

    def test_no_marker_when_unchanged(self):
        """No superscript on switch dates without topic changes."""
        rows = [
            ("1.33", date(2025, 4, 23), date(2025, 7, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 69, "Tue", date(2026, 3, 17))
        text = "\n".join(lines)
        assert "2025-07-03" in text
        assert "¹" not in text


# --- Intent 2: Warn for changes in the topics ---

class TestIntent2TopicChanges:
    """Warn for changes in the topics."""

    def test_match_cert_version_cka(self):
        assert tracker._match_cert_version("CKA", "CKA_Curriculum_v1.35.pdf") == "1.35"

    def test_match_cert_version_cks_space(self):
        assert tracker._match_cert_version("CKS", "CKS_Curriculum v1.31.pdf") == "1.31"

    def test_match_cert_version_no_match(self):
        assert tracker._match_cert_version("CKA", "CKAD_Curriculum_v1.35.pdf") is None
        assert tracker._match_cert_version("CKA", "readme.txt") is None

    def test_identical_shas_skips_download(self):
        """Method 6: identical blob SHAs → 'identical' without downloading PDFs."""
        shas = {
            "1.32": ("abc123", "CKA_Curriculum_v1.32.pdf"),
            "1.33": ("abc123", "CKA_Curriculum_v1.33.pdf"),
            "1.34": ("abc123", "CKA_Curriculum_v1.34.pdf"),
        }
        with patch.object(tracker, "get_curriculum_shas", return_value=shas), \
             patch.object(tracker, "download_pdf") as mock_dl:
            results, _ = tracker.diff_curricula("CKA", ["1.32", "1.33", "1.34"])
        mock_dl.assert_not_called()
        assert len(results) == 2
        assert results[0] == ("1.32", "1.33", "identical", [])
        assert results[1] == ("1.33", "1.34", "identical", [])

    def test_different_shas_without_pymupdf(self):
        """When SHAs differ but PyMuPDF is missing, status is 'changed-no-detail'."""
        shas = {
            "1.31": ("aaa", "old-versions/CKA_Curriculum_v1.31.pdf"),
            "1.32": ("bbb", "CKA_Curriculum_v1.32.pdf"),
        }
        with patch.object(tracker, "get_curriculum_shas", return_value=shas), \
             patch.object(tracker, "HAS_FITZ", False):
            results, _ = tracker.diff_curricula("CKA", ["1.31", "1.32"])
        assert results[0][2] == "changed-no-detail"

    def test_version_without_pdf_is_passed_over(self):
        """v1.36 was skipped: v1.37 is compared with v1.35."""
        shas = {
            "1.34": ("aaa", "old-versions/CKA_Curriculum_v1.34.pdf"),
            "1.35": ("aaa", "old-versions/CKA_Curriculum_v1.35.pdf"),
            "1.37": ("bbb", "CKA_Curriculum.pdf"),
        }
        tracker._diff_cache["pairs"]["aaa:bbb"] = {"status": "changed", "diff_lines": ["+• New"]}
        with patch.object(tracker, "get_curriculum_shas", return_value=shas):
            results, _ = tracker.diff_curricula("CKA", ["1.34", "1.35", "1.36", "1.37"])
        assert results == [("1.34", "1.35", "identical", []),
                           ("1.35", "1.37", "changed", ["+• New"])]

    def test_newest_version_without_pdf_has_no_result(self):
        shas = {"1.31": ("aaa", "old-versions/CKA_Curriculum_v1.31.pdf")}
        with patch.object(tracker, "get_curriculum_shas", return_value=shas):
            results, _ = tracker.diff_curricula("CKA", ["1.31", "1.32"])
        assert results == []

    def test_since_limits_results_not_the_comparison(self):
        """Older versions are only used as "previous", also across a gap."""
        shas = {v: (v, f"old-versions/CKA_Curriculum_v{v}.pdf")
                for v in ("1.9", "1.33", "1.35", "1.37", "1.38")}
        with patch.object(tracker, "get_curriculum_shas", return_value=shas), \
             patch.object(tracker, "HAS_FITZ", False):
            results, _ = tracker.diff_curricula(
                "CKA", ["1.9", "1.33", "1.34", "1.35", "1.36", "1.37", "1.38"], since="1.37")
        assert [r[:2] for r in results] == [("1.35", "1.37"), ("1.37", "1.38")]

    def test_count_changes(self):
        diff_lines = ["--- a", "+++ b", "@@ -1 +1 @@", "-old", "+new", " context"]
        assert tracker._count_changes(diff_lines) == 2

    def test_extract_topic_changes(self):
        diff_lines = [
            "--- v1.32", "+++ v1.33", "@@ -1 +1 @@",
            "-• Kuztomize", "+• Kustomize",
        ]
        added, removed = tracker._extract_topic_changes(diff_lines)
        assert removed == ["Kuztomize"]
        assert added == ["Kustomize"]

    def test_footnotes_markers_in_table_order(self):
        """Footnote numbers follow table row order (top to bottom)."""
        diffs = [
            ("1.31", "1.32", "changed-no-detail", []),
            ("1.32", "1.33", "changed-no-detail", []),
        ]
        file_info = {
            "1.31": ("a", "old-versions/CKA_Curriculum_v1.31.pdf"),
            "1.32": ("b", "CKA_Curriculum_v1.32.pdf"),
            "1.33": ("c", "CKA_Curriculum_v1.33.pdf"),
        }
        row_order = ["1.36", "1.35", "1.34", "1.33", "1.32", "1.31", "1.30", "1.29"]
        markers, footnotes, n = tracker.build_topic_footnotes("CKA", diffs, file_info, row_order)
        assert markers["1.33"] == "¹"  # appears first in table
        assert markers["1.32"] == "²"  # appears second
        assert len(footnotes) == 2
        assert footnotes[0].startswith("¹")
        assert footnotes[1].startswith("²")
        assert n == 2

    def test_all_footnote_kinds_numbered_in_table_order(self):
        """FAQ estimate, topic change and revision interleave by row (CKS case)."""
        diffs = [("1.32", "1.33", "changed-no-detail", [])]
        file_info = {"1.32": ("a", "old-versions/CKS_Curriculum v1.32.pdf"),
                     "1.33": ("b", "old-versions/CKS_Curriculum v1.33.pdf")}
        revision_info = {"1.32": _switch(date(2025, 2, 25), commit_count=2,
                                         last_updated=date(2025, 4, 8))}
        row_order = ["1.38", "1.37", "1.36", "1.35", "1.34", "1.33", "1.32"]
        with patch.object(tracker, "_diff_revision", return_value="Added Istio"):
            markers, footnotes, n = tracker.build_topic_footnotes(
                "CKS", diffs, file_info, row_order, start=4,
                revision_info=revision_info, estimated={"1.35"})
        assert markers == {"1.35": "⁵", "1.33": "⁶", "1.32": "⁷"}
        assert [f[0] for f in footnotes] == ["⁵", "⁶", "⁷"]
        assert "v1.35 switch date estimated via" in footnotes[0]
        assert footnotes[1].startswith("⁶ v1.32 → v1.33")
        assert footnotes[2].startswith("⁷ v1.32 curriculum revised 2025-04-08")
        assert n == 7

    def test_revision_on_upper_row_numbered_before_lower_topic_change(self):
        """A revision of a newer version comes before an older topic change."""
        diffs = [("1.32", "1.33", "changed-no-detail", [])]
        file_info = {"1.32": ("a", "x.pdf"), "1.33": ("b", "y.pdf")}
        revision_info = {"1.35": _switch(date(2026, 2, 25), commit_count=2,
                                         last_updated=date(2026, 5, 1))}
        with patch.object(tracker, "_diff_revision", return_value=None):
            markers, footnotes, _ = tracker.build_topic_footnotes(
                "CKAD", diffs, file_info, ["1.35", "1.34", "1.33"],
                revision_info=revision_info)
        assert markers == {"1.35": "¹", "1.33": "²"}

    def test_same_row_order_topic_revision_faq(self):
        diffs = [("1.34", "1.35", "changed-no-detail", [])]
        file_info = {"1.34": ("a", "x.pdf"), "1.35": ("b", "y.pdf")}
        revision_info = {"1.35": _switch(date(2026, 2, 25), commit_count=2,
                                         last_updated=date(2026, 5, 1))}
        with patch.object(tracker, "_diff_revision", return_value="typo"):
            markers, footnotes, _ = tracker.build_topic_footnotes(
                "CKS", diffs, file_info, ["1.35"], revision_info=revision_info,
                estimated={"1.35"})
        assert markers == {"1.35": "¹²³"}
        assert "→" in footnotes[0] and "revised" in footnotes[1] and "FAQ" in footnotes[2]

    def test_pdf_links_use_main_branch(self):
        """cncf/curriculum's default branch is main; master only redirects."""
        link = tracker._pdf_link({"1.31": ("a", "old-versions/CKA_Curriculum_v1.31.pdf")}, "1.31")
        assert link == "https://github.com/cncf/curriculum/blob/main/old-versions/CKA_Curriculum_v1.31.pdf"
        with patch.object(tracker, "_download", return_value=b"%PDF") as dl:
            Path(tracker.download_pdf("old-versions/CKA_Curriculum_v1.35.pdf")).unlink()
        assert dl.call_args.args[0].full_url == (
            "https://raw.githubusercontent.com/cncf/curriculum/main/"
            "old-versions/CKA_Curriculum_v1.35.pdf")

    def test_footnotes_global_numbering(self):
        """Footnote numbers continue from start parameter for global numbering."""
        diffs = [("1.31", "1.32", "changed-no-detail", [])]
        file_info = {
            "1.31": ("a", "old-versions/CKAD_Curriculum_v1.31.pdf"),
            "1.32": ("b", "CKAD_Curriculum_v1.32.pdf"),
        }
        row_order = ["1.32"]
        markers, footnotes, n = tracker.build_topic_footnotes("CKAD", diffs, file_info, row_order, start=2)
        assert markers["1.32"] == "³"  # third superscript (0-indexed: ¹²³)
        assert footnotes[0].startswith("³")
        assert n == 3

    def test_footnotes_major_shows_links(self):
        """Major changes show PDF links in footnotes."""
        diffs = [("1.31", "1.32", "changed", [f"+line{i}" for i in range(20)])]
        file_info = {
            "1.31": ("a", "old-versions/CKA_Curriculum_v1.31.pdf"),
            "1.32": ("b", "CKA_Curriculum_v1.32.pdf"),
        }
        row_order = ["1.32"]
        markers, footnotes, _ = tracker.build_topic_footnotes("CKA", diffs, file_info, row_order)
        assert "1.32" in markers
        assert "github.com" in footnotes[0]
        assert "v1.31 curriculum" in footnotes[0]

    def test_footnotes_small_inline(self):
        """Small changes show compact inline text in a single footnote line."""
        diffs = [("1.32", "1.33", "changed", [
            "--- v1.32", "+++ v1.33", "@@ -1 +1 @@",
            "-• Kuztomize", "+• Kustomize",
        ])]
        file_info = {
            "1.32": ("a", "CKAD_Curriculum_v1.32.pdf"),
            "1.33": ("b", "CKAD_Curriculum_v1.33.pdf"),
        }
        row_order = ["1.33"]
        markers, footnotes, _ = tracker.build_topic_footnotes("CKAD", diffs, file_info, row_order)
        assert "1.33" in markers
        assert "Removed: Kuztomize" in footnotes[0]
        assert "Added: Kustomize" in footnotes[0]
        assert len(footnotes) == 1

    def test_footnotes_skip_identical(self):
        """Identical pairs get no markers."""
        diffs = [("1.33", "1.34", "identical", [])]
        row_order = ["1.34"]
        markers, footnotes, n = tracker.build_topic_footnotes("CKA", diffs, {}, row_order)
        assert markers == {}
        assert footnotes == []
        assert n == 0

    def test_footnotes_changed_no_detail_shows_links(self):
        """changed-no-detail (no PyMuPDF) still shows PDF links."""
        diffs = [("1.31", "1.32", "changed-no-detail", [])]
        file_info = {
            "1.31": ("aaa", "old-versions/CKA_Curriculum_v1.31.pdf"),
            "1.32": ("bbb", "CKA_Curriculum_v1.32.pdf"),
        }
        row_order = ["1.32"]
        markers, footnotes, _ = tracker.build_topic_footnotes("CKA", diffs, file_info, row_order)
        assert "github.com" in footnotes[0]

    def test_format_diff_output_detailed(self):
        """--diff format shows full diff in code blocks."""
        diff_lines = ["--- v1.31", "+++ v1.32", "@@ -1 +1 @@", "-old", "+new"]
        diffs = [("1.31", "1.32", "changed", diff_lines)]
        lines = tracker.format_diff_output("CKA", diffs)
        text = "\n".join(lines)
        assert "```diff" in text
        assert "-old" in text
        assert "+new" in text

    def test_format_diff_output_changed_no_detail(self):
        """--diff format says so when a changed PDF could not be read."""
        diffs = [("1.31", "1.32", "changed-no-detail", [])]
        lines = tracker.format_diff_output("CKA", diffs)
        text = "\n".join(lines)
        assert "*PDF not available*" in text

    def test_br_after_legend_when_footnotes_exist(self):
        """Legend line gets <br> when footnotes follow."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        def mock_diff(cert, versions, since=None):
            if cert == "CKA":
                return [("1.31", "1.32", "changed-no-detail", [])], {
                    "1.31": ("a", "old-versions/CKA_Curriculum_v1.31.pdf"),
                    "1.32": ("b", "CKA_Curriculum_v1.32.pdf"),
                }
            return [], {}

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", side_effect=mock_diff):
            output, code, _ = tracker.generate(today=date(2026, 3, 17))

        # CKA has a footnote → legend should end with <br>
        lines = output.split("\n")
        for i, line in enumerate(lines):
            if line.startswith("~ Predicted:") and line.endswith("<br>"):
                # Next line should be a footnote
                assert lines[i + 1].startswith("¹"), f"Expected footnote after legend<br>, got: {lines[i + 1]}"
                break
        else:
            pytest.fail("No legend line with <br> found in output")

    def test_no_br_when_no_footnotes(self):
        """Legend line has no <br> when there are no footnotes."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            output, code, _ = tracker.generate(today=date(2026, 3, 17))

        for line in output.split("\n"):
            if line.startswith("~ Predicted:"):
                assert not line.endswith("<br>"), f"Legend should not have <br> without footnotes: {line}"

    def test_br_between_multiple_footnotes(self):
        """Non-final footnotes get <br>, last footnote does not."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        def mock_diff(cert, versions, since=None):
            if cert == "CKA":
                return [
                    ("1.31", "1.32", "changed-no-detail", []),
                    ("1.32", "1.33", "changed-no-detail", []),
                ], {
                    "1.31": ("a", "old-versions/CKA_Curriculum_v1.31.pdf"),
                    "1.32": ("b", "CKA_Curriculum_v1.32.pdf"),
                    "1.33": ("c", "CKA_Curriculum_v1.33.pdf"),
                }
            return [], {}

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", side_effect=mock_diff):
            output, code, _ = tracker.generate(today=date(2026, 3, 17))

        lines = output.split("\n")
        # Find the CKA footnotes (¹ and ²)
        fn_lines = [l for l in lines if l.startswith("¹") or l.startswith("²")]
        assert len(fn_lines) == 2, f"Expected 2 CKA footnotes, got {fn_lines}"
        assert fn_lines[0].endswith("<br>"), "First footnote should end with <br>"
        assert not fn_lines[1].endswith("<br>"), "Last footnote should not end with <br>"


# --- Intent 2: Mid-version curriculum revisions ---

class TestMidVersionRevision:
    """Detect mid-version curriculum updates."""

    def test_detection_from_commit_count(self):
        """commit_count > 1 in tracker.json means the PDF was updated after initial publish."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            if minor not in dates:
                return None
            # CKS 1.35 was revised (current version, no later switch to filter)
            if cert == "CKS" and minor == "1.35":
                return _switch(dates[minor], commit_count=3,
                               last_updated=date(2026, 5, 10))
            return _switch(dates[minor])

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        assert data["CKS"]["curriculum_revised"] is True
        assert data["CKS"]["revision_date"] == "2026-05-10"
        assert data["CKA"]["curriculum_revised"] is False
        assert data["CKA"]["revision_date"] is None

    def test_no_revision_when_single_commit(self):
        """commit_count == 1 means no revision."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        for cert in ("CKA", "CKAD", "CKS"):
            assert data[cert]["curriculum_revised"] is False
            assert data[cert]["revision_date"] is None

    def test_revision_footnote_without_pymupdf(self):
        """Revised version gets a footnote with links when detail unavailable."""
        revision_info = {
            "1.32": {
                "switch_date": date(2025, 2, 25),
                "last_updated": date(2025, 4, 8),
                "commit_count": 2,
                "filename": "CKS_Curriculum v1.32.pdf",
                "first_sha": "aaa",
                "latest_sha": "bbb",
                "commit_dates": [date(2025, 4, 8), date(2025, 2, 25)],
                "commit_shas": ["bbb", "aaa"],
            }
        }
        diffs = []
        file_info = {}
        row_order = ["1.33", "1.32", "1.31"]

        with patch.object(tracker, "_diff_revision", return_value=None):
            markers, footnotes, n = tracker.build_topic_footnotes(
                "CKS", diffs, file_info, row_order, revision_info=revision_info)

        assert "1.32" in markers
        assert len(footnotes) == 1
        assert "revised" in footnotes[0]
        assert "2025-04-08" in footnotes[0]
        assert "[initial]" in footnotes[0]
        assert "[revised]" in footnotes[0]
        assert "aaa" in footnotes[0]  # first_sha in initial link
        assert "bbb" in footnotes[0]  # latest_sha in revised link
        assert n == 1

    def test_revision_footnote_with_detail(self):
        """When PyMuPDF can diff, show what changed."""
        revision_info = {
            "1.32": {
                "switch_date": date(2025, 2, 25),
                "last_updated": date(2025, 4, 8),
                "commit_count": 2,
                "filename": "CKS_Curriculum v1.32.pdf",
                "first_sha": "aaa",
                "latest_sha": "bbb",
                "commit_dates": [date(2025, 4, 8), date(2025, 2, 25)],
                "commit_shas": ["bbb", "aaa"],
            }
        }
        diffs = []
        file_info = {}
        row_order = ["1.32"]

        with patch.object(tracker, "_diff_revision",
                         return_value="Added: Istio alongside Cilium"):
            markers, footnotes, _ = tracker.build_topic_footnotes(
                "CKS", diffs, file_info, row_order, revision_info=revision_info)

        assert "Added: Istio alongside Cilium" in footnotes[0]
        assert "2025-04-08" in footnotes[0]

    def test_revision_marker_appended_to_topic_change_marker(self):
        """A version with both cross-version change and revision gets both markers."""
        diffs = [("1.31", "1.32", "changed-no-detail", [])]
        file_info = {
            "1.31": ("a", "old-versions/CKS_Curriculum_v1.31.pdf"),
            "1.32": ("b", "CKS_Curriculum v1.32.pdf"),
        }
        revision_info = {
            "1.32": {
                "switch_date": date(2025, 2, 25),
                "last_updated": date(2025, 4, 8),
                "commit_count": 2,
                "filename": "CKS_Curriculum v1.32.pdf",
                "first_sha": "aaa",
                "latest_sha": "bbb",
                "commit_dates": [date(2025, 4, 8), date(2025, 2, 25)],
                "commit_shas": ["bbb", "aaa"],
            }
        }
        row_order = ["1.32"]

        with patch.object(tracker, "_diff_revision", return_value=None):
            markers, footnotes, n = tracker.build_topic_footnotes(
                "CKS", diffs, file_info, row_order, revision_info=revision_info)

        # Two footnotes: cross-version (¹) and revision (²)
        assert markers["1.32"] == "¹²"
        assert len(footnotes) == 2
        assert footnotes[0].startswith("¹")
        assert footnotes[1].startswith("²")
        assert "revised" in footnotes[1]
        assert n == 2

    def test_revision_only_flags_current_version_in_tracker(self):
        """Only the current version gets curriculum_revised in tracker.json."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            if minor not in dates:
                return None
            # 1.35 was revised (current version, no later switch to filter)
            if minor == "1.35":
                return _switch(dates[minor], commit_count=3,
                               last_updated=date(2026, 5, 10))
            return _switch(dates[minor])

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        # Current version is 1.35 — it's revised
        assert data["CKA"]["curriculum_revised"] is True
        assert data["CKA"]["revision_date"] == "2026-05-10"

    def test_faq_override_resets_revision(self):
        """FAQ override clears curriculum_revised."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            if cert == "CKS":
                dates = {"1.34": date(2025, 10, 28)}
                if minor not in dates:
                    return None
                return _switch(dates[minor], commit_count=2,
                               last_updated=date(2025, 12, 1))
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        faq = {"CKA": "1.35", "CKAD": "1.35", "CKS": "1.35"}

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})), \
             patch.object(tracker, "fetch_faq_versions", return_value=faq):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        # CKS was overridden to 1.35 by FAQ — revision cleared
        assert data["CKS"]["curriculum_revised"] is False
        assert data["CKS"]["revision_date"] is None

    def test_normalize_topics_extracts_bullets(self):
        """Extracts bullet-point topics from PDF text."""
        lines = ["Section Header", "• First topic", "• Second topic"]
        topics = tracker._normalize_topics(lines)
        assert topics == {"First topic", "Second topic"}

    def test_normalize_topics_strips_boilerplate(self):
        """Boilerplate text is not joined to the last topic."""
        lines = [
            "• Last real topic",
            "Cloud native computing uses an open source software stack",
        ]
        topics = tracker._normalize_topics(lines)
        assert topics == {"Last real topic"}

    def test_normalize_topics_strips_section_headers(self):
        """Section percentage headers are not joined to topics."""
        lines = [
            "• Use Ingress rules to expose applications",
            "25% - Application Environment, Configuration and Security",
            "• Next topic in different section",
        ]
        topics = tracker._normalize_topics(lines)
        assert "Use Ingress rules to expose applications" in topics
        assert "Next topic in different section" in topics
        assert len(topics) == 2

    def test_normalize_topics_fixes_ligatures(self):
        """PDF ligatures are replaced with plain ASCII."""
        lines = ["• Certi\ufb01cation exam"]  # ﬁ ligature
        topics = tracker._normalize_topics(lines)
        assert topics == {"Certification exam"}

    def test_normalize_topics_joins_continuation(self):
        """Continuation lines are joined to the previous bullet."""
        lines = [
            "• Implement Pod-to-Pod encryption",
            "using Cilium",
            "• Next topic",
        ]
        topics = tracker._normalize_topics(lines)
        assert "Implement Pod-to-Pod encryption using Cilium" in topics
        assert "Next topic" in topics

    def test_diff_revision_uses_set_comparison(self):
        """Set-based comparison surfaces real topic changes through reformatting noise."""
        old_lines = [
            "Section", "• Implement Pod-to-Pod encryption using Cilium",
            "• Use Kubernetes audit logs",
        ]
        new_lines = [
            "Reformatted Section", "• Implement Pod-to-Pod encryption (Cilium, Istio)",
            "• Use Kubernetes audit logs",
        ]
        info = {
            "filename": "CKS_Curriculum v1.32.pdf",
            "first_sha": "aaa", "latest_sha": "bbb",
        }

        with patch.object(tracker, "HAS_FITZ", True), \
             patch.object(tracker, "download_pdf",
                         side_effect=["old.pdf", "new.pdf"]), \
             patch.object(tracker, "extract_pdf_text",
                         side_effect=[old_lines, new_lines]), \
             patch("os.unlink"):
            result = tracker._diff_revision(info)

        assert "Removed: Implement Pod-to-Pod encryption using Cilium" in result
        assert "Added: Implement Pod-to-Pod encryption (Cilium, Istio)" in result


# --- Intent 3: Machine-readable output for downstream automation ---

class TestIntent3TrackerJson:
    """Machine-readable output for downstream automation."""

    def test_tracker_data_has_all_certs(self):
        """tracker_data includes entries for CKA, CKAD, CKS."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        assert "CKA" in data
        assert "CKAD" in data
        assert "CKS" in data

    def test_tracker_data_version_is_current(self):
        """version reflects the most recent actual (non-predicted) switch."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        assert data["CKA"]["version"] == "1.35"
        assert data["CKAD"]["version"] == "1.35"
        assert data["CKS"]["version"] == "1.35"

    def test_tracker_data_topics_changed_true(self):
        """topics_changed is true when curriculum changed for the current version."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        def mock_diff(cert, versions, since=None):
            if cert == "CKA":
                return [("1.34", "1.35", "changed-no-detail", [])], {
                    "1.34": ("a", "old-versions/CKA_Curriculum_v1.34.pdf"),
                    "1.35": ("b", "CKA_Curriculum_v1.35.pdf"),
                }
            return [], {}

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", side_effect=mock_diff):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        assert data["CKA"]["topics_changed"] is True
        assert data["CKAD"]["topics_changed"] is False

    def test_tracker_data_updated_field(self):
        """updated field matches the today parameter."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        assert data["updated"] == "2026-03-17"

    def test_tracker_data_none_on_failure(self):
        """tracker_data is None when generate() fails."""
        tracker._errors.clear()
        with patch.object(tracker, "released_versions", return_value=None):
            _, code, data = tracker.generate(today=date(2026, 3, 17))
        assert code == 2
        assert data is None

    def test_tracker_data_structure(self):
        """Each cert entry has all required fields with correct types."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        for cert in ("CKA", "CKAD", "CKS"):
            assert isinstance(data[cert]["version"], str)
            assert isinstance(data[cert]["topics_changed"], bool)
            assert isinstance(data[cert]["curriculum_revised"], bool)
            assert data[cert]["revision_date"] is None  # no revisions in this test
            assert isinstance(data[cert]["overdue"], bool)
            assert isinstance(data[cert]["version_in_1w"], str)
            assert isinstance(data[cert]["version_in_2w"], str)
            assert isinstance(data[cert]["version_in_1m"], str)

    def test_tracker_data_overdue_false(self):
        """overdue is false when no predicted switch is past due."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        for cert in ("CKA", "CKAD", "CKS"):
            assert data[cert]["overdue"] is False

    def test_tracker_data_overdue_true(self):
        """overdue is true when a predicted switch is past due."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            if cert == "CKS":
                dates = {"1.34": date(2025, 10, 28)}
            else:
                dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        assert data["CKS"]["overdue"] is True
        assert data["CKS"]["version"] == "1.34"
        assert data["CKA"]["overdue"] is False

    def test_tracker_data_version_in_no_upcoming_switch(self):
        """version_in_X equals current version when no switch is predicted within horizon."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        # Next switch (1.36) predicted ~June 2026, well beyond all horizons
        assert data["CKA"]["version_in_1w"] == "1.35"
        assert data["CKA"]["version_in_2w"] == "1.35"
        assert data["CKA"]["version_in_1m"] == "1.35"

    def test_tracker_data_version_in_with_overdue_switch(self):
        """version_in_X reflects the overdue predicted version."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            if cert == "CKS":
                dates = {"1.34": date(2025, 10, 28)}
            else:
                dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            _, _, data = tracker.generate(today=date(2026, 3, 17))

        # CKS 1.35 predicted switch is overdue → all horizons show 1.35
        assert data["CKS"]["version_in_1w"] == "1.35"
        assert data["CKS"]["version_in_2w"] == "1.35"
        assert data["CKS"]["version_in_1m"] == "1.35"


# --- Tactic E: FAQ cross-validation ---

@pytest.fixture(autouse=True)
def _no_prev_tracker():
    """Isolate tests from the repo's real tracker.json and reset log state."""
    tracker._errors.clear()
    tracker._warnings.clear()
    with patch.object(tracker, "_load_prev_tracker", return_value={}):
        yield


def _cks_lagging_switch(cert, minor):
    """CKS commits stop at 1.34; CKA/CKAD have 1.35."""
    if cert == "CKS":
        dates = {"1.34": date(2025, 10, 28)}
    else:
        dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
    return _switch(dates[minor]) if minor in dates else None


class TestTacticEFaqValidation:
    """Linux Foundation FAQ page validates current cert versions."""

    FAQ_135 = {"CKA": "1.35", "CKAD": "1.35", "CKS": "1.35"}

    def _generate(self, faq, today=date(2026, 3, 17), cert_switch=None):
        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date",
                          side_effect=cert_switch or _cks_lagging_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})), \
             patch.object(tracker, "fetch_faq_versions", return_value=faq):
            return tracker.generate(today=today)

    def test_fetch_faq_versions_parses_html(self):
        """Parses cert versions from FAQ HTML."""
        html = (b'<p>The CKA exam environment is currently running Kubernetes v1.35</p>'
                b'<p>The CKAD exam environment is currently running Kubernetes v1.35</p>'
                b'<p>The CKS exam environment is currently running Kubernetes v1.34</p>')
        mock_resp = Mock()
        mock_resp.read.return_value = html
        mock_resp.__enter__ = Mock(return_value=mock_resp)
        mock_resp.__exit__ = Mock(return_value=False)

        with patch.object(tracker, "urlopen", return_value=mock_resp):
            result = _real_fetch_faq_versions()

        assert result == {"CKA": "1.35", "CKAD": "1.35", "CKS": "1.34"}

    def test_fetch_faq_versions_returns_none_on_failure(self):
        """Returns None when FAQ page cannot be fetched."""
        with patch.object(tracker, "urlopen", side_effect=URLError("timeout")):
            result = _real_fetch_faq_versions()
        assert result is None

    def test_faq_overrides_tracker_when_newer(self):
        """FAQ version overrides tracker_data when FAQ is newer."""
        _, _, data = self._generate(self.FAQ_135)

        assert data["CKS"]["version"] == "1.35"
        assert data["CKS"]["overdue"] is False
        assert data["CKS"]["topics_changed"] is False

    def test_faq_override_first_seen_records_today(self):
        """First detection: warning (not error), exit 0, today persisted."""
        output, code, data = self._generate(self.FAQ_135)

        assert code == 0
        assert data["CKS"]["faq_confirmed"] == "2026-03-17"
        assert any("faq-override-CKS" in w["source"] for w in tracker._warnings)
        assert not tracker._errors
        # Table shows the estimated date, ~-marked, with an explanatory footnote
        assert "~2026-03-17" in output
        assert "switch date estimated via" in output
        assert "(https://docs.linuxfoundation.org/tc-docs/certification/faq-cka-ckad-cks#what-application-version-is-running-in-the-exam-environment): first seen 2026-03-17" in output
        assert "CNCF has not published" not in output

    def test_faq_override_reuses_persisted_date(self):
        """Later runs reuse the confirmed date from tracker.json, silently."""
        prev = {"CKS": {"version": "1.35", "faq_confirmed": "2026-03-01"}}
        with patch.object(tracker, "_load_prev_tracker", return_value=prev):
            output, code, data = self._generate(self.FAQ_135)

        assert code == 0
        assert data["CKS"]["version"] == "1.35"
        assert data["CKS"]["faq_confirmed"] == "2026-03-01"
        assert "estimated via [FAQ CKA, CKAD & CKS]" in output and ": first seen 2026-03-01" in output
        assert not tracker._warnings
        assert not tracker._errors

    def test_faq_unreachable_uses_persisted_confirmation(self):
        """If the FAQ can't be fetched, a persisted confirmation still applies."""
        prev = {"CKS": {"version": "1.35", "faq_confirmed": "2026-03-01"}}
        with patch.object(tracker, "_load_prev_tracker", return_value=prev):
            _, code, data = self._generate(None)

        assert code == 0
        assert data["CKS"]["version"] == "1.35"
        assert data["CKS"]["faq_confirmed"] == "2026-03-01"

    def test_faq_override_dropped_when_commits_catch_up(self):
        """Once the curriculum PDF lands, commit data wins and the field goes away."""
        def all_switched(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        prev = {"CKS": {"version": "1.35", "faq_confirmed": "2026-03-01"}}
        with patch.object(tracker, "_load_prev_tracker", return_value=prev):
            _, code, data = self._generate(self.FAQ_135, cert_switch=all_switched)

        assert code == 0
        assert data["CKS"]["version"] == "1.35"
        assert "faq_confirmed" not in data["CKS"]

    def test_faq_override_updates_version_in_fields(self):
        """FAQ override also updates version_in_* if they were lower."""
        _, _, data = self._generate(self.FAQ_135)

        assert data["CKS"]["version_in_1w"] == "1.35"
        assert data["CKS"]["version_in_2w"] == "1.35"
        assert data["CKS"]["version_in_1m"] == "1.35"

    def test_faq_prestaging_warns_not_errors(self):
        """Commits ahead of FAQ (normal publication order) is a warning, exit 0."""
        def all_switched(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        faq = {"CKA": "1.34", "CKAD": "1.34", "CKS": "1.34"}
        _, code, data = self._generate(faq, cert_switch=all_switched)

        assert code == 0
        assert data["CKA"]["version"] == "1.35"
        assert any("faq-mismatch" in w["source"] for w in tracker._warnings)
        assert not tracker._errors

    def test_faq_no_override_when_matching(self):
        """Nothing logged when FAQ versions match commit-derived versions."""
        def all_switched(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        _, code, _ = self._generate(self.FAQ_135, cert_switch=all_switched)

        assert code == 0
        assert not any("faq" in e["source"] for e in tracker._errors)
        assert not any("faq" in w["source"] for w in tracker._warnings)

    def test_faq_failure_does_not_break(self):
        """FAQ fetch failure doesn't affect normal operation."""
        def all_switched(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        output, code, data = self._generate(None, cert_switch=all_switched)

        assert code == 0
        assert output is not None
        assert data["CKA"]["version"] == "1.35"

    def test_version_key_comparison(self):
        """_version_key produces correct sort order."""
        assert tracker._version_key("1.35") > tracker._version_key("1.34")
        assert tracker._version_key("1.35") == tracker._version_key("1.35")
        assert tracker._version_key("2.0") > tracker._version_key("1.99")


# --- Skipped versions and past FAQ-only switches ---

@pytest.fixture(autouse=True)
def _no_faq_switches():
    """Isolate tests from the repo's real FAQ_SWITCHES."""
    with patch.object(tracker, "FAQ_SWITCHES", {}):
        yield


SAMPLE_ENDOFLIFE_137 = [
    {"cycle": "1.37", "releaseDate": "2026-08-26", "eol": "2027-10-28", "latest": "1.37.1"},
    {"cycle": "1.36", "releaseDate": "2026-04-22", "eol": "2027-06-28", "latest": "1.36.4"},
] + SAMPLE_ENDOFLIFE[:5]


def _skipped_136_switch(cert, minor):
    """Exams went 1.35 → 1.37; CKS 1.35 never had a curriculum PDF."""
    dates = {"1.37": date(2026, 10, 15), "1.35": date(2026, 3, 3),
             "1.34": date(2025, 10, 28), "1.33": date(2025, 7, 3)}
    if cert == "CKS":
        dates.pop("1.35")
    return _switch(dates[minor]) if minor in dates else None


class TestSkippedVersions:
    """A version the exam jumped over is history, not an overdue prediction."""

    TODAY = date(2026, 12, 2)

    def _generate(self, faq_switches=None, cert_switch=_skipped_136_switch):
        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE_137), \
             patch.object(tracker, "cert_switch_date", side_effect=cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 12, 16)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})), \
             patch.object(tracker, "FAQ_SWITCHES", faq_switches or {}):
            return tracker.generate(today=self.TODAY)

    @staticmethod
    def _row(output, cert, minor):
        section = output.split(f"### [{cert}]")[1].split("### ")[0]
        return next(l for l in section.splitlines() if l.startswith(f"| {minor} "))

    def test_format_table_marks_skipped_row(self):
        """No switch below a real switch → 'skipped', no Day, no Days, no Overdue."""
        rows = [
            ("1.37", date(2026, 8, 26), date(2026, 10, 15), True, False, False),
            ("1.36", date(2026, 4, 22), None, True, False, False),
            ("1.35", date(2025, 12, 17), date(2026, 3, 3), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 65, "Tue", self.TODAY)
        row = next(l for l in lines if l.startswith("| 1.36 "))
        assert row == "| 1.36 | 2026-04-22  | skipped     |      |    — |"
        assert "Overdue" not in "\n".join(lines)

    def test_fixed_rows_still_get_eol_marker(self):
        """Skipped and FAQ-estimated rows gain the EOL * like any other row."""
        rows = [
            ("1.37", date(2026, 8, 26), date(2026, 11, 3), True, False, False),
            ("1.36", date(2026, 4, 22), None, False, False, False),
            ("1.35", date(2025, 12, 17), date(2026, 5, 28), False, False, False),
        ]
        lines = tracker.format_table("CKS", rows, 69, "Tue", self.TODAY,
                                     estimated={"1.35"})
        assert "| 1.36 | 2026-04-22* | skipped     |      |    — |" in lines
        assert any(l.startswith("| 1.35 | 2025-12-17* | ~2026-05-28 ") for l in lines)

    def test_format_table_no_switch_above_switches_is_not_skipped(self):
        """A future version without a date is a dash, not 'skipped'."""
        rows = [
            ("1.38", None, None, True, True, False),
            ("1.37", date(2026, 8, 26), date(2026, 10, 15), True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 65, "Tue", self.TODAY)
        assert "skipped" not in "\n".join(lines)

    def test_predicted_row_does_not_mark_older_rows_skipped(self):
        """Only a real switch makes older date-less rows skipped."""
        rows = [
            ("1.37", date(2026, 8, 26), date(2026, 10, 28), True, False, True),
            ("1.36", date(2026, 4, 22), None, True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 63, "Wed", self.TODAY)
        assert "skipped" not in "\n".join(lines)

    def test_skipped_version_not_predicted_nor_overdue(self):
        """End to end: 1.36 has no prediction, the table no Overdue column."""
        output, code, data = self._generate()

        assert code == 0
        for cert in ("CKA", "CKAD", "CKS"):
            assert "skipped" in self._row(output, cert, "1.36")
            assert data[cert]["overdue"] is False
            assert data[cert]["version"] == "1.37"
        assert "Overdue" not in output

    def test_upcoming_version_still_predicted(self):
        """The next version keeps its ~prediction after a skip."""
        output, _, _ = self._generate()
        assert "~" in self._row(output, "CKA", "1.38")

    def test_skipped_version_does_not_affect_version_in(self):
        """version_in_* stay on the current version, never the skipped one."""
        _, _, data = self._generate()
        for key in ("version_in_1w", "version_in_2w", "version_in_1m"):
            assert data["CKA"][key] == "1.37"

    def test_cks_135_without_faq_switch_is_skipped(self):
        """Without a known FAQ date, CKS 1.35 also reads 'skipped'."""
        output, _, _ = self._generate()
        assert "skipped" in self._row(output, "CKS", "1.35")

    def test_faq_switch_restores_estimated_row_and_footnote(self):
        """A past FAQ-only switch keeps its ~date, ~Days and footnote."""
        output, code, data = self._generate({"CKS": {"1.35": (date(2026, 5, 28), "still v1.34 on 2026-05-27")}})

        assert code == 0
        row = self._row(output, "CKS", "1.35")
        assert "~2026-05-28 ¹" in row
        assert "~Thu" in row and "~162" in row
        assert "¹ v1.35 switch date estimated via" in output
        assert "(https://docs.linuxfoundation.org/tc-docs/certification/faq-cka-ckad-cks#what-application-version-is-running-in-the-exam-environment): still v1.34 on 2026-05-27" in output
        assert "CNCF has not published" not in output
        assert data["CKS"]["overdue"] is False
        assert data["CKS"]["version"] == "1.37"
        assert "faq_confirmed" not in data["CKS"]
        # 1.36 is still skipped; CKA is unaffected
        assert "skipped" in self._row(output, "CKS", "1.36")
        assert "~" not in self._row(output, "CKA", "1.35")

    def test_faq_switch_does_not_feed_prediction_average(self):
        """The estimated date stays out of the lag average and its basis."""
        without, _, _ = self._generate()
        with_faq, _, _ = self._generate({"CKS": {"1.35": (date(2026, 5, 28), "still v1.34 on 2026-05-27")}})
        legend = lambda out: next(l for l in out.split("### [CKS]")[1].splitlines()
                                  if l.startswith("~ Predicted")).removesuffix("<br>")
        assert legend(without) == legend(with_faq)

    def test_commit_switch_wins_over_faq_switch(self):
        """If the curriculum PDF appears after all, the commit date is used."""
        def cks_has_135(cert, minor):
            dates = {"1.37": date(2026, 10, 15), "1.35": date(2026, 3, 3),
                     "1.34": date(2025, 10, 28), "1.33": date(2025, 7, 3)}
            return _switch(dates[minor]) if minor in dates else None

        output, _, _ = self._generate({"CKS": {"1.35": (date(2026, 5, 28), "still v1.34 on 2026-05-27")}},
                                      cert_switch=cks_has_135)
        row = self._row(output, "CKS", "1.35")
        assert "2026-03-03" in row and "~" not in row
        assert "estimated via" not in output

    @staticmethod
    def _legend(output, cert):
        section = output.split(f"### [{cert}]")[1]
        return next(l for l in section.splitlines() if l.startswith("~ Predicted"))

    def test_catch_up_switch_left_out_of_average(self):
        """The 1.37 switch after skipped 1.36 (50d) does not feed the average."""
        output, _, _ = self._generate()
        # 1.35: 76d, 1.34: 62d, 1.33: 71d → 70d; with 1.37 it would be 65d
        assert "K8s GA + 70d avg (v1.33–v1.35)" in self._legend(output, "CKA")

    def test_switch_without_skip_stays_in_average(self):
        """Without a skipped version below it, 1.37 counts as usual."""
        def no_skip(cert, minor):
            dates = {"1.37": date(2026, 10, 15), "1.36": date(2026, 6, 30),
                     "1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        output, _, _ = self._generate(cert_switch=no_skip)
        assert "(v1.34–v1.37)" in self._legend(output, "CKA")

    def test_gap_at_bottom_is_missing_data_not_skip(self):
        """Rows without a switch below the oldest switch read '—', not 'skipped'."""
        rows = [
            ("1.37", date(2026, 8, 26), date(2026, 10, 15), True, False, False),
            ("1.36", date(2026, 4, 22), None, True, False, False),
        ]
        lines = tracker.format_table("CKA", rows, 65, "Tue", self.TODAY)
        assert "| 1.36 | 2026-04-22  | —           |      |    — |" in lines

    def test_gap_at_bottom_does_not_exclude_switch_from_average(self):
        """A switch above missing old data is no catch-up."""
        def old_data_missing(cert, minor):
            dates = {"1.37": date(2026, 10, 15), "1.36": date(2026, 6, 30)}
            return _switch(dates[minor]) if minor in dates else None

        output, _, _ = self._generate(cert_switch=old_data_missing)
        assert "(v1.36–v1.37)" in self._legend(output, "CKA")

    def test_faq_switch_ignored_while_version_is_predicted(self):
        """A live (not yet skipped) prediction is left to the FAQ override."""
        def cks_lagging(cert, minor):
            dates = {"1.34": date(2025, 10, 28), "1.33": date(2025, 7, 3)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=cks_lagging), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})), \
             patch.object(tracker, "FAQ_SWITCHES", {"CKS": {"1.35": (date(2026, 5, 28), "still v1.34 on 2026-05-27")}}):
            output, _, data = tracker.generate(today=date(2026, 3, 17))

        assert "2026-05-28" not in output
        assert data["CKS"]["overdue"] is True


# --- Intent 4: Schema validation catches bad data ---

class TestIntent4Validation:
    """Schema validation detects API changes early."""

    def test_valid_endoflife_response(self):
        tracker.validate_endoflife(SAMPLE_ENDOFLIFE)  # should not raise

    def test_endoflife_rejects_empty(self):
        with pytest.raises(ValueError, match="4\\+ items"):
            tracker.validate_endoflife([])

    def test_endoflife_rejects_missing_keys(self):
        bad = [{"cycle": "1.35"}, {"cycle": "1.34"}, {"cycle": "1.33"}, {"cycle": "1.32"}]
        with pytest.raises(ValueError, match="missing keys"):
            tracker.validate_endoflife(bad)

    def test_endoflife_rejects_non_list(self):
        with pytest.raises(ValueError, match="Expected list"):
            tracker.validate_endoflife({"error": "not found"})

    def test_valid_commits_response(self):
        sample = [{"commit": {"committer": {"date": "2026-03-03T18:12:56Z"}}}]
        tracker.validate_commits(sample)  # should not raise

    def test_commits_rejects_missing_date(self):
        bad = [{"commit": {"author": {}}}]
        with pytest.raises(ValueError, match="committer date"):
            tracker.validate_commits(bad)

    def test_commits_rejects_non_list(self):
        with pytest.raises(ValueError, match="Expected list"):
            tracker.validate_commits("not a list")


# --- Intent 4: Exit codes for workflow ---

class TestIntent4ExitCodes:
    """Script exits with correct codes so the workflow knows what to do."""

    def test_exit_2_on_new_major_version(self):
        """A Kubernetes 2.x release fails loudly instead of adding a wrong 1.x row."""
        versions = [{"cycle": "2.0", "releaseDate": "2030-04-22", "eol": False}] + SAMPLE_ENDOFLIFE
        with patch.object(tracker, "released_versions", return_value=versions), \
             patch.object(tracker, "next_release_date") as nrd:
            output, code, data = tracker.generate(today=date(2030, 5, 1))
        assert code == 2
        assert output is None and data is None
        assert [e["source"] for e in tracker._errors] == ["version-major"]
        nrd.assert_not_called()

    def test_exit_2_when_no_versions(self):
        """Critical failure when K8s versions can't be fetched."""
        tracker._errors.clear()
        with patch.object(tracker, "released_versions", return_value=None):
            output, code, data = tracker.generate(today=date(2026, 3, 17))
        assert code == 2
        assert output is None
        assert data is None

    def test_exit_0_when_all_ok(self):
        """Success when all data is available."""
        tracker._errors.clear()

        def mock_cert_switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE), \
             patch.object(tracker, "cert_switch_date", side_effect=mock_cert_switch), \
             patch.object(tracker, "next_release_date", return_value=date(2026, 4, 22)), \
             patch.object(tracker, "diff_curricula", return_value=([], {})):
            output, code, data = tracker.generate(today=date(2026, 3, 17))

        assert code == 0
        assert output is not None
        assert "### [CKA](" in output
        assert "### [CKAD](" in output
        assert "### [CKS](" in output
        assert "EOL" in output  # global footer
        assert data is not None


# --- Pure function tests ---

class TestPureFunctions:
    def test_nearest_weekday_same_day(self):
        # 2026-06-30 is a Tuesday (weekday=1)
        assert tracker.nearest_weekday(date(2026, 6, 30), 1) == date(2026, 6, 30)

    def test_nearest_weekday_snap_forward(self):
        # 2026-06-29 (Mon) → nearest Tue = 2026-06-30
        assert tracker.nearest_weekday(date(2026, 6, 29), 1) == date(2026, 6, 30)

    def test_nearest_weekday_snap_backward(self):
        # 2026-07-01 (Wed) → nearest Tue = 2026-06-30
        assert tracker.nearest_weekday(date(2026, 7, 1), 1) == date(2026, 6, 30)

    def test_predict_switch(self):
        deltas = [76, 62, 71, 68]
        switch_dates = [date(2026, 3, 3), date(2025, 10, 28), date(2025, 7, 3), date(2025, 2, 17)]
        ga = date(2026, 4, 22)
        result, avg_lag, _ = tracker.predict_switch(ga, deltas, switch_dates)
        assert avg_lag == 69
        # 2026-04-22 + 69d = 2026-06-30 (Tue), already nearest Tue
        assert result == date(2026, 6, 30)

    def test_parse_ordinal_date(self):
        assert tracker._parse_ordinal_date("22nd April 2026") == date(2026, 4, 22)
        assert tracker._parse_ordinal_date("1st January 2025") == date(2025, 1, 1)
        assert tracker._parse_ordinal_date("3rd March 2026") == date(2026, 3, 3)

    def test_filter_outliers_normal_data(self):
        """Normal data passes through unchanged."""
        recent = [64, 71, 76, 63]
        reference = [64, 71, 76, 63, 55, 62]
        assert tracker.filter_outliers(recent, reference) == [64, 71, 76, 63]

    def test_filter_outliers_removes_extreme(self):
        """A value beyond μ+2σ of the reference set is excluded."""
        # reference: μ=65.2, σ=6.7, upper=78.6
        reference = [64, 71, 76, 63, 55, 62]
        recent = [95, 64, 71, 76]
        filtered = tracker.filter_outliers(recent, reference)
        assert 95 not in filtered
        assert filtered == [64, 71, 76]

    def test_filter_outliers_too_few_reference(self):
        """With < 3 reference points, no filtering occurs."""
        assert tracker.filter_outliers([90, 60], [90, 60]) == [90, 60]

    def test_filter_outliers_all_identical(self):
        """Zero std → no filtering."""
        assert tracker.filter_outliers([50, 50], [50, 50, 50]) == [50, 50]

    def test_filter_outliers_fallback_if_all_removed(self):
        """If filtering would remove everything, return original."""
        # All values are outliers relative to a very different reference
        recent = [200, 210]
        reference = [50, 51, 52, 53, 54, 55]  # upper bound ~59
        result = tracker.filter_outliers(recent, reference)
        assert result == [200, 210]


# --- Tactic D: Fallback parsers ---

class TestTacticDFallbacks:
    """Multiple fallback parsers reduce chance of silent failure."""

    def test_next_release_date_table_format(self):
        """Primary: parse table row format."""
        with patch.object(tracker, "fetch_raw", return_value=SAMPLE_SIG_README):
            result = tracker.next_release_date("1.36")
        assert result == date(2026, 4, 22)

    def test_next_release_date_bullet_format(self):
        """Fallback: parse bullet point format."""
        bullet = "- **Wednesday 22nd April 2026**: Week 15 — Kubernetes v1.36.0 released"
        with patch.object(tracker, "fetch_raw", return_value=bullet):
            result = tracker.next_release_date("1.36")
        assert result == date(2026, 4, 22)

    def test_cks_filename_patterns(self):
        """CKS has 3 filename patterns tried in order."""
        assert len(tracker.CERT_FILE_PATTERNS["CKS"]) >= 3

    def test_cert_switch_falls_back_to_contents_listing(self):
        """When pattern-based lookup fails, contents listing is tried."""
        contents = [{"name": "CKA_Curriculum_v1.35.pdf"}]
        commits = [{"commit": {"committer": {"date": "2026-03-03T18:12:56Z"}}, "sha": "abc123"}]

        def mock_fetch(url):
            if "contents" in url:
                return contents
            return commits

        with patch.object(tracker, "_cert_switch_from_patterns", return_value=None), \
             patch.object(tracker, "fetch_json", side_effect=mock_fetch):
            result = tracker.cert_switch_date("CKA", "1.35")

        assert result["switch_date"] == date(2026, 3, 3)
        assert result["commit_count"] == 1



def _commit(day, sha):
    return {"commit": {"committer": {"date": f"{day}T12:00:00Z"}}, "sha": sha}


class TestRootListingFilter:
    """A file gone from the repo root: its newest commit is the move/removal."""

    # CKAD v1.35 as in cncf/curriculum: added 2026-02-25, root copy removed 2026-10-15
    COMMITS = [_commit("2026-10-15", "d57cd5d"), _commit("2026-02-25", "d50919e")]

    def _info(self, root, commits=None):
        def mock_fetch(url):
            if url == tracker.CURRICULUM_CONTENTS:
                if isinstance(root, Exception):
                    raise root
                return [{"name": n} for n in root]
            return commits or self.COMMITS

        tracker._root_listing, tracker._root_listing_loaded = None, False  # new run
        with patch.object(tracker, "fetch_json", side_effect=mock_fetch):
            return tracker._cert_switch_from_patterns("CKAD", "1.35")

    def test_removed_file_drops_removal_commit(self):
        """Removal is no revision: one commit left, links point to the real file."""
        info = self._info(root=["CKAD_Curriculum_v1.37.pdf"])
        assert info["commit_count"] == 1
        assert info["switch_date"] == date(2026, 2, 25)
        assert info["last_updated"] == date(2026, 2, 25)
        assert info["latest_sha"] == "d50919e"
        assert info["commit_dates"] == [date(2026, 2, 25)]

    def test_file_in_root_keeps_all_commits(self):
        """A file still in the root keeps its newest commit as a revision."""
        info = self._info(root=["CKAD_Curriculum_v1.35.pdf"])
        assert info["commit_count"] == 2
        assert info["latest_sha"] == "d57cd5d"

    def test_genuine_revision_before_move_is_kept(self):
        """Only the move is dropped; an earlier real revision survives."""
        commits = [_commit("2026-10-15", "move"), _commit("2026-05-19", "rev"),
                   _commit("2026-02-25", "add")]
        info = self._info(root=[], commits=commits)
        assert info["commit_count"] == 2
        assert info["last_updated"] == date(2026, 5, 19)
        assert info["latest_sha"] == "rev"
        assert info["switch_date"] == date(2026, 2, 25)

    def test_single_commit_never_emptied(self):
        """A lone commit is kept even if the file is absent from the root."""
        info = self._info(root=[], commits=[_commit("2026-02-25", "add")])
        assert info["commit_count"] == 1
        assert info["switch_date"] == date(2026, 2, 25)

    def test_removed_file_recorded_in_cache(self):
        """A file gone from the live listing is persisted for later runs."""
        self._info(root=["CKAD_Curriculum_v1.37.pdf"])
        assert tracker._diff_cache["root_removed"] == ["CKAD_Curriculum_v1.35.pdf"]
        assert tracker._diff_cache_dirty

    def test_listing_failure_uses_cached_removal(self):
        """A failed listing falls back to the cache: the removal stays dropped."""
        self._info(root=["CKAD_Curriculum_v1.37.pdf"])
        info = self._info(root=URLError("timeout"))
        assert info["commit_count"] == 1
        assert info["latest_sha"] == "d50919e"
        assert [w["source"] for w in tracker._warnings] == ["curriculum-root"]
        assert not tracker._errors

    def test_listing_failure_without_cache_keeps_commits(self):
        """No listing and no cached entry: nothing is dropped, one warning."""
        info = self._info(root=URLError("timeout"))
        assert info["commit_count"] == 2
        assert tracker._diff_cache["root_removed"] == []
        assert [w["source"] for w in tracker._warnings] == ["curriculum-root"]

    def test_listing_fetched_once_per_run_even_on_failure(self):
        """A down API costs one request (one timeout), not one per version."""
        calls = []

        def mock_fetch(url):
            if url == tracker.CURRICULUM_CONTENTS:
                calls.append(url)
                raise URLError("timeout")
            return self.COMMITS

        with patch.object(tracker, "fetch_json", side_effect=mock_fetch):
            tracker._cert_switch_from_patterns("CKAD", "1.35")
            tracker._cert_switch_from_patterns("CKA", "1.35")
        assert len(calls) == 1
        assert len(tracker._warnings) == 1

    def test_listing_fetched_once_under_concurrent_prefetch(self):
        """Parallel pre-fetch threads share one listing request."""
        import threading
        import time
        calls = []

        def slow_fetch(url):
            calls.append(url)
            time.sleep(0.05)
            return [{"name": "CKAD_Curriculum_v1.37.pdf"}]

        with patch.object(tracker, "fetch_json", side_effect=slow_fetch):
            threads = [threading.Thread(target=tracker._gone_from_root,
                                        args=(f"CKAD_Curriculum_v1.3{i}.pdf",))
                       for i in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        assert len(calls) == 1
        assert len(tracker._diff_cache["root_removed"]) == 6  # none is v1.37

    def test_reappeared_file_leaves_cache(self):
        """A file back in the root is no longer treated as removed."""
        self._info(root=["CKAD_Curriculum_v1.37.pdf"])
        info = self._info(root=["CKAD_Curriculum_v1.35.pdf"])
        assert info["commit_count"] == 2
        assert tracker._diff_cache["root_removed"] == []

    def test_cache_roundtrip_keeps_removed_files(self, tmp_path, monkeypatch):
        """root_removed survives save and reload; junk entries are ignored."""
        monkeypatch.chdir(tmp_path)
        tracker._cache_root_removed("CKAD_Curriculum_v1.35.pdf", True)
        tracker.save_diff_cache()
        tracker._diff_cache = None
        assert tracker._load_diff_cache()["root_removed"] == ["CKAD_Curriculum_v1.35.pdf"]

        (tmp_path / "diff-cache.json").write_text('{"root_removed": ["a.pdf", 3]}')
        tracker._diff_cache = None
        assert tracker._load_diff_cache()["root_removed"] == ["a.pdf"]



class TestCuratedFootnotes:
    """Hand-written footnote texts replace the generated ones."""

    FILE_INFO = {"1.32": ("old", "old-versions/CKAD_Curriculum_v1.32.pdf"),
                 "1.33": ("new", "CKAD_Curriculum_v1.33.pdf")}
    DIFF = [("1.32", "1.33", "changed", ["-• Kuztomize", "+• Kustomize"])]

    def _footnotes(self, curated, diffs=None, file_info=None, revision_info=None):
        with patch.object(tracker, "CURATED_FOOTNOTES", curated):
            _, footnotes, _ = tracker.build_topic_footnotes(
                "CKAD", diffs if diffs is not None else self.DIFF,
                file_info or self.FILE_INFO, ["1.33", "1.32"], 0, revision_info)
        return footnotes

    def test_pair_uses_curated_text(self):
        fns = self._footnotes({"old:new": "fixed typo: Ku~~z~~stomize"})
        assert fns == ["¹ v1.32 → v1.33: fixed typo: Ku~~z~~stomize"]

    def test_pair_links_placeholder_expands(self):
        fns = self._footnotes({"old:new": "Added: X. {links}"})
        assert "Added: X. [v1.32 curriculum](" in fns[0]
        assert "· [v1.33 curriculum](" in fns[0]
        assert "{links}" not in fns[0]

    def test_pair_without_curated_text_is_generated(self):
        fns = self._footnotes({})
        assert fns == ["¹ v1.32 → v1.33 topics changed: Removed: Kuztomize · Added: Kustomize"]

    def test_curated_text_follows_sha_not_version(self):
        """A new blob (e.g. a re-published PDF) falls back to generated text."""
        info = dict(self.FILE_INFO, **{"1.33": ("newer", "CKAD_Curriculum_v1.33.pdf")})
        fns = self._footnotes({"old:new": "fixed typo"}, file_info=info)
        assert "Removed: Kuztomize" in fns[0]

    def test_revision_uses_curated_text_without_download(self):
        info = _switch(date(2025, 2, 18), commit_count=2, last_updated=date(2025, 5, 19))
        with patch.object(tracker, "CURATED_FOOTNOTES", {"aaa:bbb": "fixed minor typos"}), \
             patch.object(tracker, "download_pdf") as dl:
            assert tracker._diff_revision(info) == "fixed minor typos"
        dl.assert_not_called()

    def test_curated_keys_are_sha_pairs(self):
        for key in tracker.CURATED_FOOTNOTES:
            assert re.fullmatch(r"[0-9a-f]{40}:[0-9a-f]{40}", key), key

    def test_curated_texts_cite_no_footnote_numbers(self):
        """Footnote numbers shift; a curated text must not reference one."""
        for text in tracker.CURATED_FOOTNOTES.values():
            assert not set(text) & set(tracker.SUPERSCRIPTS), text



class TestPdfNeededMarker:
    """CI installs PyMuPDF only when a run needed it for an uncached diff."""

    FILE_INFO = {"1.32": ("old", "a.pdf"), "1.33": ("new", "b.pdf")}

    def _diff(self, cached=False):
        if cached:
            tracker._cache_pair("old", "new", "identical", [])
        with patch.object(tracker, "get_curriculum_shas", return_value=self.FILE_INFO), \
             patch.object(tracker, "HAS_FITZ", False), \
             patch.object(tracker, "download_pdf") as dl:
            tracker.diff_curricula("CKAD", ["1.32", "1.33"])
        dl.assert_not_called()

    def test_uncached_pair_without_pymupdf_sets_marker(self, tmp_path, monkeypatch):
        marker = tmp_path / "pdf-needed"
        monkeypatch.setenv("PDF_NEEDED_MARKER", str(marker))
        self._diff()
        tracker.report_pdf_needed()
        assert marker.exists()
        assert [w["source"] for w in tracker._warnings] == ["pymupdf"]
        assert not tracker._errors

    def test_cached_pair_needs_no_pymupdf(self, tmp_path, monkeypatch):
        marker = tmp_path / "pdf-needed"
        monkeypatch.setenv("PDF_NEEDED_MARKER", str(marker))
        self._diff(cached=True)
        tracker.report_pdf_needed()
        assert not marker.exists()
        assert not tracker._warnings

    def test_no_marker_file_without_env_var(self, tmp_path, monkeypatch):
        """Local runs only warn; no file appears."""
        monkeypatch.delenv("PDF_NEEDED_MARKER", raising=False)
        monkeypatch.chdir(tmp_path)
        self._diff()
        tracker.report_pdf_needed()
        assert list(tmp_path.iterdir()) == []
        assert [w["source"] for w in tracker._warnings] == ["pymupdf"]

    def test_uncached_revision_sets_flag(self):
        info = _switch(date(2025, 2, 18), commit_count=2, last_updated=date(2025, 5, 19))
        with patch.object(tracker, "HAS_FITZ", False):
            assert tracker._diff_revision(info) is None
        assert tracker._pdf_needed

    def test_curated_revision_needs_no_pymupdf(self):
        info = _switch(date(2025, 2, 18), commit_count=2, last_updated=date(2025, 5, 19))
        with patch.object(tracker, "HAS_FITZ", False), \
             patch.object(tracker, "CURATED_FOOTNOTES", {"aaa:bbb": "typo"}):
            tracker._diff_revision(info)
        assert not tracker._pdf_needed


class TestCrashExitCode:
    """A crash must exit 2 (critical), never 1 (degraded, which CI commits)."""

    def test_uncaught_exception_exits_2(self):
        with patch.object(tracker, "main", side_effect=RuntimeError("boom")), \
             pytest.raises(SystemExit) as exc:
            tracker.run()
        assert exc.value.code == 2

    @pytest.mark.parametrize("code", [0, 1, 2])
    def test_regular_exit_codes_pass_through(self, code):
        with patch.object(tracker, "main", side_effect=SystemExit(code)), \
             pytest.raises(SystemExit) as exc:
            tracker.run()
        assert exc.value.code == code

    def test_keyboard_interrupt_passes_through(self):
        with patch.object(tracker, "main", side_effect=KeyboardInterrupt), \
             pytest.raises(KeyboardInterrupt):
            tracker.run()


# --- SHA-keyed diff cache ---

@pytest.fixture(autouse=True)
def _fresh_diff_cache():
    """Isolate every test from the repo's diff-cache.json and from each other."""
    tracker._diff_cache = {"pairs": {}, "revisions": {}, "root_removed": [],
                                              "readme_versions": {}}
    tracker._diff_cache_dirty = False
    tracker._diff_cache_corrupt = False
    tracker._pdf_needed = False
    tracker._root_listing, tracker._root_listing_loaded = None, False
    # No version labels, no waiting between attempts, unless a test sets them
    tracker._readme_history = {cert: [] for cert in tracker.CERTS}
    with patch.object(tracker, "RETRY_DELAYS", (0, 0)):
        yield
    tracker._readme_history = None
    tracker._diff_cache = None
    tracker._diff_cache_dirty = False
    tracker._diff_cache_corrupt = False
    tracker._root_listing, tracker._root_listing_loaded = None, False


class TestDiffCache:
    """PDF diff results are cached by immutable SHA pairs across runs."""

    SHAS = {
        "1.31": ("aaa", "old-versions/CKA_Curriculum_v1.31.pdf"),
        "1.32": ("bbb", "CKA_Curriculum_v1.32.pdf"),
    }

    def test_pair_cache_hit_skips_download(self):
        tracker._diff_cache["pairs"]["aaa:bbb"] = {
            "status": "changed", "diff_lines": ["-• Old", "+• New"],
        }
        with patch.object(tracker, "get_curriculum_shas", return_value=self.SHAS), \
             patch.object(tracker, "download_pdf") as mock_dl:
            results, _ = tracker.diff_curricula("CKA", ["1.31", "1.32"])
        mock_dl.assert_not_called()
        assert results[0] == ("1.31", "1.32", "changed", ["-• Old", "+• New"])

    def test_pair_cache_populated_on_compute(self):
        with patch.object(tracker, "get_curriculum_shas", return_value=self.SHAS), \
             patch.object(tracker, "download_pdf", return_value="/dev/null"), \
             patch.object(tracker, "extract_pdf_text", side_effect=[["• Old"], ["• New"]]), \
             patch.object(tracker, "HAS_FITZ", True), \
             patch("os.unlink"):
            results, _ = tracker.diff_curricula("CKA", ["1.31", "1.32"])
        assert results[0][2] == "changed"
        cached = tracker._diff_cache["pairs"]["aaa:bbb"]
        assert cached["status"] == "changed"
        assert cached["diff_lines"] == results[0][3]
        assert tracker._diff_cache_dirty

    def test_pair_download_failure_not_cached(self):
        """Transient failures must be retried next run, not cached."""
        with patch.object(tracker, "get_curriculum_shas", return_value=self.SHAS), \
             patch.object(tracker, "download_pdf", return_value=None), \
             patch.object(tracker, "HAS_FITZ", True):
            results, _ = tracker.diff_curricula("CKA", ["1.31", "1.32"])
        assert results[0][2] == "changed-no-detail"
        assert tracker._diff_cache["pairs"] == {}
        assert not tracker._diff_cache_dirty

    def test_revision_cache_hit_skips_download(self):
        tracker._diff_cache["revisions"]["first:latest"] = "Added: Istio"
        info = {"first_sha": "first", "latest_sha": "latest", "filename": "x.pdf"}
        with patch.object(tracker, "download_pdf") as mock_dl:
            assert tracker._diff_revision(info) == "Added: Istio"
        mock_dl.assert_not_called()

    def test_revision_cached_none_is_a_hit(self):
        """A cached 'no topic changes' result must not trigger a recompute."""
        tracker._diff_cache["revisions"]["first:latest"] = None
        info = {"first_sha": "first", "latest_sha": "latest", "filename": "x.pdf"}
        with patch.object(tracker, "download_pdf") as mock_dl:
            assert tracker._diff_revision(info) is None
        mock_dl.assert_not_called()

    def test_revision_cache_populated_on_compute(self):
        info = {"first_sha": "first", "latest_sha": "latest", "filename": "x.pdf"}
        with patch.object(tracker, "download_pdf", return_value="/dev/null"), \
             patch.object(tracker, "extract_pdf_text",
                          side_effect=[["• Cilium"], ["• Cilium", "• Istio"]]), \
             patch.object(tracker, "HAS_FITZ", True), \
             patch("os.unlink"):
            detail = tracker._diff_revision(info)
        assert detail == "Added: Istio"
        assert tracker._diff_cache["revisions"]["first:latest"] == "Added: Istio"

    def test_save_and_reload_roundtrip(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tracker, "DIFF_CACHE_FILE", str(tmp_path / "diff-cache.json"))
        tracker._cache_pair("aaa", "bbb", "changed", ["+• New"])
        tracker._cache_revision("first", "latest", None)
        tracker.save_diff_cache()

        tracker._diff_cache = None
        cache = tracker._load_diff_cache()
        assert cache["pairs"]["aaa:bbb"] == {"status": "changed", "diff_lines": ["+• New"]}
        assert cache["revisions"]["first:latest"] is None

    def test_save_skipped_when_clean(self, tmp_path, monkeypatch):
        cache_file = tmp_path / "diff-cache.json"
        monkeypatch.setattr(tracker, "DIFF_CACHE_FILE", str(cache_file))
        tracker.save_diff_cache()
        assert not cache_file.exists()

    def test_corrupt_cache_file_starts_fresh(self, tmp_path, monkeypatch):
        cache_file = tmp_path / "diff-cache.json"
        cache_file.write_text("{not json")
        monkeypatch.setattr(tracker, "DIFF_CACHE_FILE", str(cache_file))
        tracker._diff_cache = None
        assert tracker._load_diff_cache() == {"pairs": {}, "revisions": {}, "root_removed": [],
                                              "readme_versions": {}}
        assert [e["source"] for e in tracker._errors] == ["diff-cache"]

    @pytest.mark.parametrize("content", ["{not json", "[1, 2]"])
    def test_corrupt_cache_file_never_overwritten(self, tmp_path, monkeypatch, content):
        """New entries in a run must not replace an unreadable file."""
        cache_file = tmp_path / "diff-cache.json"
        cache_file.write_text(content)
        monkeypatch.setattr(tracker, "DIFF_CACHE_FILE", str(cache_file))
        tracker._diff_cache = None
        tracker._cache_pair("aaa", "bbb", "changed", [])
        tracker.save_diff_cache()
        assert cache_file.read_text() == content

    def test_missing_cache_file_is_no_error(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tracker, "DIFF_CACHE_FILE", str(tmp_path / "nope.json"))
        tracker._diff_cache = None
        tracker._load_diff_cache()
        assert not tracker._errors

    def test_atomic_write_keeps_old_file_on_failure(self, tmp_path):
        """A failing dump leaves the previous file intact and cleans up .tmp."""
        path = tmp_path / "tracker.json"
        path.write_text('{"old": true}\n')
        with pytest.raises(TypeError):
            tracker._write_json_atomic(str(path), {"bad": object()})
        assert path.read_text() == '{"old": true}\n'
        assert [p.name for p in tmp_path.iterdir()] == ["tracker.json"]

    def test_atomic_write_replaces_and_cleans_up(self, tmp_path):
        path = tmp_path / "tracker.json"
        path.write_text("{}\n")
        tracker._write_json_atomic(str(path), {"new": 1})
        assert path.read_text() == '{\n  "new": 1\n}\n'
        assert [p.name for p in tmp_path.iterdir()] == ["tracker.json"]

    def test_missing_cache_file_starts_fresh(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tracker, "DIFF_CACHE_FILE", str(tmp_path / "nope.json"))
        tracker._diff_cache = None
        assert tracker._load_diff_cache() == {"pairs": {}, "revisions": {}, "root_removed": [],
                                              "readme_versions": {}}


# --- Unversioned curriculum files (cncf/curriculum since 2026-12-10) ---

SAMPLE_ENDOFLIFE_138 = [
    {"cycle": "1.38", "releaseDate": "2026-12-16", "eol": "2028-02-28", "latest": "1.38.2"},
] + SAMPLE_ENDOFLIFE_137[:6]


class FakeCurriculum:
    """cncf/curriculum served through fetch_json: files, commits, README labels."""

    def __init__(self):
        self.commits = {}  # path -> commits, newest first
        self.readmes = {}  # commit SHA -> README text
        self.head = ""     # README on main
        self.root, self.old = [], []
        self.urls = []

    def commit(self, path, day, sha):
        self.commits.setdefault(path, []).insert(0, _commit(day, sha))

    def readme(self, day, sha, head=True, **versions):
        text = "\n".join(f"* [Certified ({c})]({c}_Curriculum.pdf) (v{v})"
                         for c, v in versions.items())
        self.commit("README.md", day, sha)
        self.readmes[sha] = text
        if head:
            self.head = text

    def fetch(self, url):
        import base64
        from urllib.parse import parse_qs, urlparse
        self.urls.append(url)
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        if url == tracker.CURRICULUM_CONTENTS:
            return self.root
        if parsed.path.endswith("/contents/old-versions"):
            return self.old
        if parsed.path.endswith("/contents/README.md"):
            text = self.readmes[query["ref"][0]] if "ref" in query else self.head
            return {"content": base64.b64encode(text.encode()).decode()}
        if parsed.path.endswith("/commits"):
            return self.commits.get(query["path"][0], [])
        raise AssertionError(f"unexpected request: {url}")


@pytest.fixture
def curriculum():
    """The real state on 2026-12-24: files renamed, all exams on v1.37."""
    repo = FakeCurriculum()
    for cert, day in (("CKA", "2026-10-15"), ("CKAD", "2026-10-01"), ("CKS", "2026-11-03")):
        versioned = tracker.CERT_FILE_PATTERNS[cert][0].format(v="1.37")
        repo.commit(versioned, day, f"add-{cert}")
        repo.commit(versioned, "2026-12-10", "rename")
        repo.commit(f"{cert}_Curriculum.pdf", "2026-12-10", "rename")
        repo.root.append({"name": f"{cert}_Curriculum.pdf", "sha": f"blob-{cert}-137"})
    repo.readme("2026-12-10", "rename", CKA="1.37", CKAD="1.37", CKS="1.37")
    tracker._readme_history = None
    with patch.object(tracker, "fetch_json", side_effect=repo.fetch):
        yield repo


class TestUnversionedCurriculum:
    """<EXAM>_Curriculum.pdf: the version comes from the root README."""

    def test_parse_readme_versions(self):
        text = ("* [Certified Kubernetes Administrator (CKA)](CKA_Curriculum.pdf) (v1.38)\n"
                "* [Certified Kubernetes Application Developer (CKAD)](CKAD_Curriculum.pdf) (v1.37)\n"
                "* [Certified Kubernetes Security Specialist (CKS)](CKS_Curriculum.pdf)\n"
                "* [Prometheus Certified Associate (PCA)](PCA_Curriculum.pdf) (v2.0)\n")
        assert tracker._parse_readme_versions(text) == {"CKA": "1.38", "CKAD": "1.37"}

    def test_rename_is_no_switch_and_no_revision(self, curriculum):
        """v1.37 keeps the date it was published under its old name."""
        info = tracker.cert_switch_date("CKA", "1.37")
        assert info["switch_date"] == date(2026, 10, 15)
        assert info["commit_count"] == 1
        assert tracker.cert_switch_date("CKA", "1.38") is None

    def test_switch_with_unchanged_pdf(self, curriculum):
        """An identical PDF leaves no commit; label and archive give the date."""
        curriculum.commit("old-versions/CKA_Curriculum_v1.37.pdf", "2027-02-23", "new")
        curriculum.readme("2027-02-23", "new", CKA="1.38", CKAD="1.37", CKS="1.37")
        info = tracker.cert_switch_date("CKA", "1.38")
        assert info["switch_date"] == date(2027, 2, 23)
        assert info["commit_count"] == 1
        assert tracker.cert_switch_date("CKA", "1.37")["switch_date"] == date(2026, 10, 15)
        assert tracker.cert_switch_date("CKAD", "1.38") is None

    @pytest.mark.parametrize("archived, labelled", [
        ("2027-02-23", "2027-03-15"),  # README label updated later
        ("2027-03-15", "2027-02-23"),  # previous PDF archived later
        (None, "2027-02-23"),          # previous PDF never archived
    ])
    def test_first_evidence_dates_the_switch(self, curriculum, archived, labelled):
        if archived:
            curriculum.commit("old-versions/CKA_Curriculum_v1.37.pdf", archived, "archive")
        curriculum.readme(labelled, "label", CKA="1.38")
        assert tracker.cert_switch_date("CKA", "1.38")["switch_date"] == date(2027, 2, 23)

    def test_reverted_label_is_no_switch(self, curriculum):
        curriculum.readme("2027-01-10", "typo", CKA="1.38")
        curriculum.readme("2027-01-11", "revert", CKA="1.37")
        assert tracker.cert_switch_date("CKA", "1.38") is None

    def test_branch_commit_with_old_label_does_not_undo_switch(self, curriculum):
        """A README edit on an older branch is dated later but shows v1.37."""
        curriculum.readme("2027-02-23", "new", CKA="1.38")
        curriculum.readme("2027-03-01", "branch", head=False, CKA="1.37")
        assert tracker.cert_switch_date("CKA", "1.38")["switch_date"] == date(2027, 2, 23)

    def test_skipped_version_has_no_switch(self, curriculum):
        curriculum.readme("2027-06-20", "new", CKA="1.39")
        assert tracker.cert_switch_date("CKA", "1.38") is None
        assert tracker.cert_switch_date("CKA", "1.39")["switch_date"] == date(2027, 6, 20)

    def test_changed_pdf_with_switch_is_no_revision(self, curriculum):
        """PDF and README commits of one pull request can be days apart."""
        curriculum.commit("CKA_Curriculum.pdf", "2027-02-20", "pdf")
        curriculum.commit("old-versions/CKA_Curriculum_v1.37.pdf", "2027-02-23", "new")
        curriculum.readme("2027-02-23", "new", CKA="1.38")
        assert tracker.cert_switch_date("CKA", "1.37")["commit_count"] == 1
        assert tracker.cert_switch_date("CKA", "1.38")["commit_count"] == 1

    def test_mid_version_revision_belongs_to_live_version(self, curriculum):
        curriculum.commit("CKA_Curriculum.pdf", "2027-01-20", "rev137")
        curriculum.commit("CKA_Curriculum.pdf", "2027-02-23", "new")
        curriculum.readme("2027-02-23", "new", CKA="1.38")
        curriculum.commit("CKA_Curriculum.pdf", "2027-04-08", "rev138")

        old = tracker.cert_switch_date("CKA", "1.37")
        assert (old["switch_date"], old["last_updated"]) == (date(2026, 10, 15), date(2027, 1, 20))
        assert (old["first_sha"], old["latest_sha"]) == ("rename", "rev137")
        new = tracker.cert_switch_date("CKA", "1.38")
        assert (new["switch_date"], new["last_updated"]) == (date(2027, 2, 23), date(2027, 4, 8))
        assert (new["first_sha"], new["latest_sha"]) == ("new", "rev138")
        assert new["filename"] == "CKA_Curriculum.pdf"

    def test_readme_versions_cached_by_commit(self, curriculum):
        """A later run fetches only the README at commits it has not seen."""
        tracker.cert_switch_date("CKA", "1.38")
        assert tracker._diff_cache["readme_versions"]["rename"]["CKA"] == "1.37"
        assert tracker._diff_cache_dirty
        curriculum.urls.clear()
        tracker._readme_history = None
        curriculum.readme("2027-02-23", "new", CKA="1.38", CKAD="1.37", CKS="1.37")
        tracker.cert_switch_date("CKA", "1.38")
        assert [u for u in curriculum.urls if "?ref=" in u] == [
            f"{tracker.CURRICULUM_CONTENTS}README.md?ref=new"]

    def test_incomplete_readme_versions_not_cached(self, curriculum):
        """After a format change, an updated parser must see the commit again."""
        curriculum.readme("2027-02-23", "new-format", CKA="1.38")
        tracker.cert_switch_date("CKA", "1.38")
        assert "new-format" not in tracker._diff_cache["readme_versions"]

    def test_missing_label_is_reported(self, curriculum):
        """A changed README format degrades the run instead of passing silently."""
        curriculum.head = "* Certified Kubernetes Administrator (CKA)"
        assert tracker.cert_switch_date("CKA", "1.37")["switch_date"] == date(2026, 10, 15)
        assert "curriculum-readme-CKA" in [e["source"] for e in tracker._errors]

    def test_shas_map_unversioned_file_to_shown_version(self, curriculum):
        curriculum.old = [{"name": "CKA_Curriculum_v1.35.pdf", "sha": "blob-135"}]
        assert tracker.get_curriculum_shas("CKA") == {
            "1.37": ("blob-CKA-137", "CKA_Curriculum.pdf"),
            "1.35": ("blob-135", "old-versions/CKA_Curriculum_v1.35.pdf")}

    def test_shas_archived_version_wins_over_outdated_label(self, curriculum):
        """New PDF published, README still on v1.37: don't pass it off as v1.37."""
        curriculum.old = [{"name": "CKA_Curriculum_v1.37.pdf", "sha": "blob-137"}]
        assert tracker.get_curriculum_shas("CKA") == {
            "1.37": ("blob-137", "old-versions/CKA_Curriculum_v1.37.pdf")}

    def test_generate_after_switch(self, curriculum):
        """End to end: exact date, no ~, and the topic change is reported."""
        for cert in tracker.CERTS:
            curriculum.commit(f"old-versions/{cert}_Curriculum_v1.37.pdf", "2027-02-23", "new")
        curriculum.readme("2027-02-23", "new", CKA="1.38", CKAD="1.38", CKS="1.38")
        curriculum.root = [{"name": f"{c}_Curriculum.pdf", "sha": f"blob-{c}-138"}
                           for c in tracker.CERTS]
        curriculum.old = [{"name": f"{c}_Curriculum_v1.37.pdf", "sha": f"blob-{c}-137"}
                          for c in tracker.CERTS]
        for cert in tracker.CERTS:
            tracker._diff_cache["pairs"][f"blob-{cert}-137:blob-{cert}-138"] = {
                "status": "changed", "diff_lines": ["+\u2022 New topic"]}
        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE_138), \
             patch.object(tracker, "next_release_date", return_value=None), \
             patch.object(tracker, "fetch_faq_versions",
                          return_value=dict.fromkeys(tracker.CERTS, "1.38")):
            output, code, data = tracker.generate(today=date(2027, 2, 26))
        assert code == 0
        assert output.count("| 1.38 | 2026-12-16  | 2027-02-23 ") == 3
        assert "v1.37 → v1.38 topics changed: Added: New topic" in output
        for cert in tracker.CERTS:
            assert data[cert]["version"] == "1.38"
            assert data[cert]["topics_changed"] is True
            assert "faq_confirmed" not in data[cert]


class TestNetworkFailureIsNotMissingData:
    """A failed request must not be published as "this version has no switch"."""

    def test_pattern_lookup_propagates_network_errors(self):
        with patch.object(tracker, "fetch_json", side_effect=URLError("connection reset")), \
             pytest.raises(URLError):
            tracker.cert_switch_date("CKA", "1.37")

    def test_readme_history_propagates_network_errors(self):
        tracker._readme_history = None
        with patch.object(tracker, "fetch_json", side_effect=URLError("connection reset")), \
             pytest.raises(URLError):
            tracker._curriculum_history("CKA")


class TestReleaseScheduleMissing:
    """No sig-release folder yet is normal in the first weeks after a GA."""

    @pytest.mark.parametrize("error, warnings, errors", [
        (HTTPError("u", 404, "Not Found", {}, None), ["sig-release-1.39"], []),
        (HTTPError("u", 500, "Server Error", {}, None), [], ["sig-release-1.39"]),
        (URLError("connection reset"), [], ["sig-release-1.39"]),
    ])
    def test_only_404_is_expected(self, error, warnings, errors):
        with patch.object(tracker, "fetch_raw", side_effect=error):
            assert tracker.next_release_date("1.39") is None
        assert [w["source"] for w in tracker._warnings] == warnings
        assert [e["source"] for e in tracker._errors] == errors


class TestFaqSwitchesPersist:
    """FAQ-derived dates survive the next switch (tracker.json faq_switches)."""

    def _generate(self, faq, prev, today):
        """Curriculum commits stop at v1.35; the FAQ is ahead."""
        def switch(cert, minor):
            dates = {"1.35": date(2026, 3, 3), "1.34": date(2025, 10, 28)}
            return _switch(dates[minor]) if minor in dates else None

        with patch.object(tracker, "released_versions", return_value=SAMPLE_ENDOFLIFE_137), \
             patch.object(tracker, "cert_switch_date", side_effect=switch), \
             patch.object(tracker, "next_release_date", return_value=None), \
             patch.object(tracker, "diff_curricula", return_value=([], {})), \
             patch.object(tracker, "_load_prev_tracker", return_value=prev), \
             patch.object(tracker, "fetch_faq_versions",
                          return_value=dict.fromkeys(tracker.CERTS, faq)):
            return tracker.generate(today=today)

    def test_date_kept_after_next_faq_switch(self):
        _, _, first = self._generate("1.36", {}, date(2026, 6, 30))
        assert first["CKA"]["faq_switches"] == {"1.36": "2026-06-30"}

        output, _, second = self._generate("1.37", first, date(2026, 10, 15))
        assert second["CKA"]["faq_switches"] == {"1.36": "2026-06-30", "1.37": "2026-10-15"}
        assert output.count("| 1.36 | 2026-04-22  | ~2026-06-30 ") == 3
        assert "v1.36 switch date estimated via" in output
        assert "first seen 2026-06-30" in output
        assert "Overdue" not in output

    def test_version_jumped_over_is_skipped_not_overdue(self):
        output, _, data = self._generate("1.37", {}, date(2026, 10, 15))
        assert output.count("| 1.36 | 2026-04-22  | skipped ") == 3
        assert "Overdue" not in output
        assert data["CKA"]["version"] == "1.37"

    def test_invalid_saved_date_is_ignored(self):
        prev = {"CKA": {"version": "1.35", "faq_switches": {"1.36": "soon"}}}
        _, code, data = self._generate("1.35", prev, date(2026, 10, 15))
        assert code == 0
        assert "faq_switches" not in data["CKA"]
        assert "faq-switches-CKA" in [w["source"] for w in tracker._warnings]


class TestTopicChangesInTable:
    """Which curriculum comparisons reach the table (diff_curricula for real)."""

    def _generate(self, shas, pairs):
        """v1.38 released, exams on v1.37, v1.36 skipped; oldest row is v1.32."""
        def switch(cert, minor):
            dates = {"1.37": date(2026, 10, 15), "1.35": date(2026, 3, 3),
                     "1.33": date(2025, 7, 3), "1.32": date(2025, 2, 17)}
            return _switch(dates[minor]) if minor in dates else None

        info = {v: (sha, f"old-versions/v{v}.pdf") for v, sha in shas.items()}
        for pair in pairs:
            tracker._diff_cache["pairs"][pair] = {
                "status": "changed", "diff_lines": ["+\u2022 New topic"]}
        versions = SAMPLE_ENDOFLIFE_138 + SAMPLE_ENDOFLIFE[4:]  # v1.38 – v1.29
        with patch.object(tracker, "released_versions", return_value=versions), \
             patch.object(tracker, "cert_switch_date", side_effect=switch), \
             patch.object(tracker, "next_release_date", return_value=None), \
             patch.object(tracker, "get_curriculum_shas", return_value=info):
            return tracker.generate(today=date(2026, 12, 24))

    def test_change_across_skipped_version_is_reported(self):
        output, _, data = self._generate(
            {"1.32": "a", "1.33": "a", "1.34": "a", "1.35": "a", "1.37": "b"}, ["a:b"])
        assert "v1.35 → v1.37 topics changed: Added: New topic" in output
        assert data["CKA"]["topics_changed"] is True

    def test_oldest_row_keeps_its_footnote(self):
        """v1.31 is no longer shown, but v1.32 is still compared with it."""
        output, _, data = self._generate(
            {"1.31": "a", "1.32": "b", "1.33": "b", "1.35": "b", "1.37": "b"}, ["a:b"])
        assert "| 1.31 |" not in output
        assert "| 1.32 | 2024-12-11* | 2025-02-17 ¹|" in output
        assert "¹ v1.31 → v1.32 topics changed: Added: New topic" in output
        assert data["CKA"]["topics_changed"] is False

    def test_changes_below_the_table_are_left_out(self):
        output, _, _ = self._generate(
            {"1.30": "a", "1.31": "b", "1.32": "b", "1.37": "b"}, ["a:b"])
        assert "topics changed" not in output


class TestNewReleaseCrossCheck:
    """GitHub knows a release on GA day; endoflife.date can be days late."""

    ENDOFLIFE = SAMPLE_ENDOFLIFE_137

    def _released(self, tag_response):
        self.urls = []

        def fetch(url):
            self.urls.append(url)
            if url == tracker.ENDOFLIFE_URL:
                return self.ENDOFLIFE
            if isinstance(tag_response, Exception):
                raise tag_response
            return tag_response

        with patch.object(tracker, "fetch_json", side_effect=fetch):
            return tracker.released_versions()

    def test_release_missing_at_endoflife_is_added(self):
        versions = self._released({"tag_name": "v1.38.0", "published_at": "2026-12-16T16:26:03Z"})
        assert versions[0] == {"cycle": "1.38", "releaseDate": "2026-12-16", "eol": "2028-02-15"}
        assert versions[1:] == self.ENDOFLIFE
        assert not tracker._errors

    def test_one_request_for_the_next_tag_only(self):
        """Not the release list: that is 280 KB, a 404 is 147 bytes."""
        versions = self._released(HTTPError("u", 404, "Not Found", {}, None))
        assert versions == self.ENDOFLIFE
        assert self.urls == [tracker.ENDOFLIFE_URL,
                             "https://api.github.com/repos/kubernetes/kubernetes"
                             "/releases/tags/v1.38.0"]
        assert not tracker._errors and not tracker._warnings

    @pytest.mark.parametrize("response", [
        URLError("connection reset"),
        HTTPError("u", 403, "Forbidden", {}, None),
        {"tag_name": "v1.38.0"},
        {"tag_name": "v1.38.0", "published_at": None},
    ])
    def test_failed_check_keeps_endoflife_data(self, response):
        assert self._released(response) == self.ENDOFLIFE
        assert [e["source"] for e in tracker._errors] == ["github-k8s-release"]
