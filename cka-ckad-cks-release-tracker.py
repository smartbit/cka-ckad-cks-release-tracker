#!/usr/bin/env python3
"""
Generates markdown tracking Kubernetes cert exam release adoption.

Intent 1: Quickly see when the next change in exam release is to be expected.
Intent 2: Warn for changes in the topics.
Intent 3: Machine-readable output for downstream automation.
Intent 4: Low maintenance — detect failures, archive after 30 days.

Data sources (with fallbacks — Tactic D):
  - endoflife.date/api/kubernetes.json     → fallback: GitHub kubernetes/kubernetes releases API,
                                             also asked for a release endoflife.date lacks
  - GitHub API (cncf/curriculum):
      up to v1.37, versioned file names    → fallback: list repo contents + regex match
      from v1.38, "<EXAM>_Curriculum.pdf"  → version label in the root README
  - GitHub API (kubernetes/sig-release)    → fallback: bullet format, then estimation

Cross-validation (Tactic E):
  - Linux Foundation FAQ page              → validates current cert versions in tracker.json
  - FAQ-confirmed switches (exam updated but no curriculum artifact published,
    e.g. CKS v1.35) persist across runs via tracker.json, also after a newer
    version switches, and are shown as ~-marked estimated dates with a footnote

Schema validation (Tactic C):
  - Validates API responses before use
  - Collects errors, reports to stderr
  - Exit codes: 0=ok, 1=degraded, 2=critical failure
  - Warnings (expected conditions like an FAQ override) do not degrade the exit code
  - Dropped connections and server errors are retried; if curriculum history
    still can't be fetched the run exits 2, so an incomplete table is never published

Caching:
  - diff-cache.json stores PDF diff results keyed by immutable git blob/commit
    SHAs, so entries never go stale; committed by CI alongside tracker.json.
    It is written atomically; a corrupt file is reported and left untouched
    (CI opens an issue for it)
  - Hand-written footnote texts live in CURATED_FOOTNOTES (not in the cache,
    which may be rebuilt)
  - An uncaught exception exits 2 (critical), so a crash is never committed
  - GitHub API responses (including 404s) are cached in memory for the run
  - Auth: GH_TOKEN/GITHUB_TOKEN env, else `gh auth token`; a rejected token
    (401) retries that request unauthenticated instead of failing the run

Requires: python 3.9+, gh CLI (optional, used for authenticated GitHub API).
Optional: pymupdf (for detailed topic change extraction). Only needed when a
PDF diff is not cached yet: without it the run warns and, if the env var
PDF_NEEDED_MARKER names a path, creates that file so CI can install PyMuPDF
and run again.
"""

import base64
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

ENDOFLIFE_URL = "https://endoflife.date/api/kubernetes.json"
CURRICULUM_REPO = "https://api.github.com/repos/cncf/curriculum"
CURRICULUM_COMMITS = f"{CURRICULUM_REPO}/commits"
CURRICULUM_CONTENTS = f"{CURRICULUM_REPO}/contents/"
# Since 2026-12-10 the current curriculum is always "<EXAM>_Curriculum.pdf" and
# the root README shows its version; the previous PDF moves to old-versions/
CURRENT_CURRICULUM = "{cert}_Curriculum.pdf"
ARCHIVED_CURRICULUM = "old-versions/{cert}_Curriculum_v{v}.pdf"
CURRICULUM_README_COMMITS = (f"{CURRICULUM_COMMITS}?path=README.md"
                             f"&since=2026-12-10T00:00:00Z&per_page=100")
SWITCH_GRACE = timedelta(days=7)  # PDF commits this close to a switch belong to it
K8S_RELEASES = "https://api.github.com/repos/kubernetes/kubernetes/releases?per_page=100"
K8S_RELEASE_TAG = "https://api.github.com/repos/kubernetes/kubernetes/releases/tags/v{}.0"
SIG_RELEASE_README = "https://api.github.com/repos/kubernetes/sig-release/contents/releases/release-{}/README.md"
LF_FAQ_URL = "https://docs.linuxfoundation.org/tc-docs/certification/faq-cka-ckad-cks"
LF_FAQ_ANCHOR = f"{LF_FAQ_URL}#what-application-version-is-running-in-the-exam-environment"
UA = "cka-ckad-cks-release-tracker/1.0"
RETRY_DELAYS = (1, 3)  # seconds before the second and third attempt

CERTS = ("CKA", "CKAD", "CKS")
HISTORICAL = 7  # released versions to show (supported + recent unsupported)
PREDICTION_WINDOW = 4  # last N releases used for average lag
OUTLIER_SIGMA = 2.0  # exclude deltas beyond μ ± 2σ from prediction

# Per-cert "Exam Details & Resources" pages (linked from section headings)
CERT_PAGES = {
    "CKA": "https://training.linuxfoundation.org/certification/certified-kubernetes-administrator-cka/",
    "CKAD": "https://training.linuxfoundation.org/certification/certified-kubernetes-application-developer-ckad/",
    "CKS": "https://training.linuxfoundation.org/certification/certified-kubernetes-security-specialist/",
}

# Past switches known only from the LF FAQ (CNCF never published a curriculum
# PDF), with hand-checked evidence. FAQ dates recorded live need no entry: they
# persist in tracker.json (faq_switches). An entry here replaces that date.
# Value: (estimated date, footnote note giving the evidence for it).
FAQ_SWITCHES = {
    "CKS": {"1.35": (date(2026, 5, 28),
                     "still v1.34 on 2026-05-27 (Wayback Machine), v1.35 by 2026-07-04")},
}

# Hand-written footnote texts, replacing the generated ones. Keys:
#   cross-version change: "<old blob SHA>:<new blob SHA>" (diff-cache pairs)
#   mid-version revision: "<first commit SHA>:<latest commit SHA>"
# "{links}" expands to the links to both curriculum PDFs. Don't cite footnote
# numbers: they shift when footnotes are added or removed.
CURATED_FOOTNOTES = {
    # CKA v1.31 → v1.32
    "4539732a2ffd8e75d3da21ccefc1c69fa98bdfa3:7732bda869493f67ae13705b6e8a0b79831e3541":
        "Added: Helm & Kustomize, CRDs & operators, extension interfaces "
        "(CNI, CSI, CRI), Gateway API, Network Policies, workload autoscaling, "
        "Pod admission. Removed: etcd backup and restore, choosing a CNI plugin, "
        "host networking. {links}",
    # CKAD v1.31 → v1.32
    "3d7e15e42ec77d68c31dcda1fd7ec484333bb5d9:f246fdcf39bb89ae9c38f61cede7ca247eb63b23":
        "no topic changes, sections reordered; typos introduced: "
        "Kustomize -> Kuztomize, deprecations -> depreciations",
    # CKAD v1.32 → v1.33
    "f246fdcf39bb89ae9c38f61cede7ca247eb63b23:64b0a75980923921ec5b0ecc54fceaaea3ef5a3e":
        "fixed typo: Ku~~z~~stomize",
    # CKS v1.32 → v1.33
    "fa242c851e357470dfc4b26af230fc617685a7db:6867a1b1a563fd159047bec4ec1551ca19da83bd":
        "no topic changes beyond the 2025-04-08 v1.32 revision (Istio)",
    # CKAD v1.32 revision 2025-05-19
    "1fa184a08f525048ba57578ea7a313649086c777:4d459532d84bf838ae70a6f449e01e9e5c4cfee6":
        "fixed minor typos: De~~velo~~ployment. Understand~~ing~~ requests, "
        "limits, and quotas. Understand Application -> Understand Application Security.",
    # CKS v1.32 revision 2025-04-08
    "c8f984fc6212a34dc632973bcdd2f1c951187e63:ce9e7b1d44fc812d69138de5d12e0909488f8246":
        "Added *Istio* to: Implement Pod-to-Pod encryption (Cilium, Istio)",
}


# Versioned filename patterns per cert, up to v1.37 (tried in order — Tactic D)
CERT_FILE_PATTERNS = {
    "CKA": ["CKA_Curriculum_v{v}.pdf"],
    "CKAD": [
        "CKAD_Curriculum_v{v}.pdf",
        "CKAD_Curriculum_ v{v}.pdf",
    ],
    "CKS": [
        "CKS_Curriculum v{v}.pdf",       # 1.31+: space before version
        "CKS_Curriculum_ v{v}.pdf",      # 1.28–1.30: underscore + space
        "CKS_Curriculum_v{v}.pdf",       # older: underscore only
    ],
}

# --- Error tracking ---

_errors = []
_warnings = []


def log_error(source, msg):
    _errors.append({"source": source, "message": str(msg)})
    print(f"ERROR: [{source}] {msg}", file=sys.stderr)


def log_warning(source, msg):
    """Notable but expected condition — reported, but does not degrade the exit code."""
    _warnings.append({"source": source, "message": str(msg)})
    print(f"WARNING: [{source}] {msg}", file=sys.stderr)


# --- Schema validation (Tactic C) ---

def validate_endoflife(data):
    """Validate endoflife.date response structure."""
    if not isinstance(data, list) or len(data) < 4:
        raise ValueError(f"Expected list with 4+ items, got {type(data).__name__} len={len(data) if isinstance(data, list) else 'N/A'}")
    required = {"cycle", "releaseDate", "eol"}
    for i, item in enumerate(data[:8]):
        missing = required - set(item.keys())
        if missing:
            raise ValueError(f"Item {i} (cycle={item.get('cycle','?')}) missing keys: {missing}")


def validate_commits(data):
    """Validate GitHub commits response structure."""
    if not isinstance(data, list):
        raise ValueError(f"Expected list, got {type(data).__name__}")
    for item in data[:3]:
        try:
            _ = item["commit"]["committer"]["date"]
        except (KeyError, TypeError) as e:
            raise ValueError(f"Commit missing committer date: {e}")


# --- HTTP helpers ---

_token = None
_token_checked = False
_json_cache = {}


def _get_github_token():
    """Retrieve GitHub token from environment or gh CLI once."""
    global _token, _token_checked
    if not _token_checked:
        _token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
        if not _token and shutil.which("gh"):
            try:
                r = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True, timeout=5)
                if r.returncode == 0 and r.stdout.strip():
                    _token = r.stdout.strip()
            except Exception:
                pass
        _token_checked = True
    return _token


def _download(req):
    """Read a URL's body, retrying dropped connections and server errors (5xx).

    Timeouts are not retried: each attempt already waited 30 seconds. Every
    network failure is raised as URLError (HTTPError included), also the ones
    urllib passes through as is, such as RemoteDisconnected.
    """
    for delay in (*RETRY_DELAYS, None):
        try:
            with urlopen(req, timeout=30) as resp:
                return resp.read()
        except HTTPError as e:
            if e.code < 500 or delay is None:
                raise
        except (OSError, HTTPException) as e:
            timed_out = isinstance(getattr(e, "reason", e), TimeoutError)
            if timed_out or delay is None:
                if isinstance(e, URLError):
                    raise
                raise URLError(e) from e
        time.sleep(delay)


_url_locks = {}
_url_locks_guard = threading.Lock()


def fetch_json(url):
    """Fetch JSON with in-memory caching and authenticated headers for GitHub API.

    Concurrent calls for one URL (pre-fetch threads) wait for a single request.
    """
    with _url_locks_guard:
        lock = _url_locks.setdefault(url, threading.Lock())
    with lock:
        return _fetch_json(url)


def _fetch_json(url):
    if url in _json_cache:
        data = _json_cache[url]
        if data is None:
            raise HTTPError(url, 404, "Not Found", {}, None)
        return data

    token = _get_github_token() if "api.github.com" in url else None
    headers = {"User-Agent": UA}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    req = Request(url, headers=headers)
    try:
        data = json.loads(_download(req).decode())
        _json_cache[url] = data
        return data
    except HTTPError as e:
        if e.code == 404:
            _json_cache[url] = None
            raise
        # Invalid token (401): retry unauthenticated — a stale GH_TOKEN must
        # degrade the run, not kill it; the warning exposes the bad token
        if e.code == 401 and token:
            log_warning("github-auth", "GitHub rejected the token (401); retrying unauthenticated")
            req = Request(url, headers={"User-Agent": UA})
            try:
                data = json.loads(_download(req).decode())
                _json_cache[url] = data
                return data
            except HTTPError:
                pass  # unauthenticated attempt also failed — report the 401
        # Rate limit or auth fallback to gh CLI if token wasn't available
        if "api.github.com" in url and shutil.which("gh") and not token:
            path = url.replace("https://api.github.com/", "")
            r = subprocess.run(["gh", "api", path], capture_output=True, text=True, timeout=30)
            if r.returncode == 0:
                data = json.loads(r.stdout)
                _json_cache[url] = data
                return data
        raise


def fetch_raw(url):
    """Fetch raw text content via GitHub contents API."""
    data = fetch_json(url)
    return base64.b64decode(data["content"]).decode()


# --- Data fetchers with fallbacks (Tactic D) ---

def released_versions():
    """Get K8s versions. Primary: endoflife.date, fallback: GitHub releases API."""
    # Primary
    try:
        data = fetch_json(ENDOFLIFE_URL)
        validate_endoflife(data)
        return _with_new_release(data)
    except Exception as e:
        log_error("endoflife.date", e)

    # Fallback: derive from GitHub releases
    try:
        return _released_versions_from_github()
    except Exception as e:
        log_error("github-k8s-releases-fallback", e)

    return None


def _with_new_release(versions):
    """Put a release that endoflife.date does not list yet in front.

    New minors are added there by hand, sometimes days after the GA. Asking
    GitHub for just the next tag costs one small request, normally a 404.
    """
    major, minor = versions[0]["cycle"].split(".")[:2]
    following = f"{major}.{int(minor) + 1}"
    try:
        release = fetch_json(K8S_RELEASE_TAG.format(following))
        return [_release_entry(following, release["published_at"])] + versions
    except HTTPError as e:
        if e.code != 404:
            log_error("github-k8s-release", e)
    except (URLError, KeyError, TypeError, ValueError) as e:
        log_error("github-k8s-release", e)
    return versions


def _release_entry(minor, published_at):
    """endoflife.date-style entry for a GitHub release, with an estimated EOL."""
    released = date.fromisoformat(published_at[:10])
    eol = released + timedelta(days=426)  # 14 months ≈ 426 days
    return {"cycle": minor, "releaseDate": released.isoformat(), "eol": eol.isoformat()}


def _released_versions_from_github():
    """Derive K8s version info from GitHub releases API (fallback)."""
    releases = fetch_json(K8S_RELEASES)
    versions = {}
    for r in releases:
        if r.get("prerelease") or r.get("draft"):
            continue
        m = re.match(r"v(\d+\.\d+)\.0$", r["tag_name"])
        if m:
            versions[m.group(1)] = _release_entry(m.group(1), r["published_at"])
    result = sorted(versions.values(),
                    key=lambda v: [int(x) for x in v["cycle"].split(".")], reverse=True)
    validate_endoflife(result)
    return result


def _parse_commit_dates(commits):
    """Extract dates and SHAs from a commits list (newest first)."""
    dates = []
    shas = []
    for c in commits:
        ts = c["commit"]["committer"]["date"]
        dates.append(datetime.fromisoformat(ts.replace("Z", "+00:00")).date())
        shas.append(c["sha"])
    return dates, shas


_root_listing = None
_root_listing_loaded = False
_root_listing_lock = threading.RLock()  # pre-fetch threads ask concurrently


def _root_files():
    """Names of the files in the curriculum repo root, or None if unavailable.

    Fetched once per run, failure included, so a down API costs one timeout.
    """
    global _root_listing, _root_listing_loaded
    with _root_listing_lock:
        if _root_listing_loaded:
            return _root_listing
        try:
            contents = fetch_json(CURRICULUM_CONTENTS)
        except Exception as e:
            contents = e
        if isinstance(contents, list):
            _root_listing = {f.get("name") for f in contents if isinstance(f, dict)}
        else:
            log_warning("curriculum-root",
                        f"Could not list the curriculum repo root ({contents}); "
                        f"using the cached list of files gone from the root")
        _root_listing_loaded = True
    return _root_listing


def _gone_from_root(filename):
    """Whether filename was moved out of or deleted from the repo root.

    The live listing decides and updates the cached set in diff-cache.json;
    without a listing the cached set answers. Files only leave the root, so
    the set does not go stale; one that reappears is taken out again.
    """
    with _root_listing_lock:
        gone = _load_diff_cache()["root_removed"]
        root = _root_files()
        if root is None:
            return filename in gone
        if filename not in root:
            _cache_root_removed(filename, True)
            return True
        if filename in gone:
            _cache_root_removed(filename, False)
        return False


def _switch_info(filename, commits):
    """Build the switch-info dict from a file's commits (newest first).

    A file that is no longer in the repo root was moved to old-versions/ or
    deleted. Its newest commit is that move or removal, not a curriculum
    revision (the file does not exist at that commit), so it is dropped.
    """
    validate_commits(commits)
    dates, shas = _parse_commit_dates(commits)
    if len(dates) > 1 and _gone_from_root(filename):
        dates, shas = dates[1:], shas[1:]
    return {
        "switch_date": dates[-1],
        "last_updated": dates[0],
        "commit_count": len(dates),
        "filename": filename,
        "first_sha": shas[-1],
        "latest_sha": shas[0],
        "commit_dates": dates,
        "commit_shas": shas,
    }


def _parse_readme_versions(text):
    """Exam versions shown in the curriculum repo's root README.

    Parses lines like "* [... (CKA)](CKA_Curriculum.pdf) (v1.37)".
    Returns {cert: version}, without the certs that show no version.
    """
    versions = {}
    for cert in CERTS:
        m = re.search(rf"\({cert}\)[^\n]*?\bv(\d+\.\d+)", text)
        if m:
            versions[cert] = m.group(1)
    return versions


_readme_history = None
_readme_history_lock = threading.RLock()  # pre-fetch threads ask concurrently


def _curriculum_history(cert):
    """Versions the root README has shown for a cert: [(version, first date)].

    Oldest first. The first entry is where the labels start, not a switch. A
    version newer than the one shown now was reverted and is left out. Loaded
    once per run; the versions at each README commit are cached by commit SHA.
    """
    global _readme_history
    with _readme_history_lock:
        if _readme_history is None:
            _readme_history = _load_readme_history()
    return _readme_history[cert]


def _load_readme_history():
    commits = fetch_json(CURRICULUM_README_COMMITS)
    validate_commits(commits)
    cached = _load_diff_cache()["readme_versions"]
    first_seen = {cert: {} for cert in CERTS}
    for day, sha in reversed(list(zip(*_parse_commit_dates(commits)))):
        versions = cached.get(sha)
        if versions is None:
            versions = _parse_readme_versions(
                fetch_raw(f"{CURRICULUM_CONTENTS}README.md?ref={sha}"))
            # Incomplete: maybe a new README format, so parse it again next run
            if len(versions) == len(CERTS):
                _cache_readme_versions(sha, versions)
        for cert, version in versions.items():
            if cert in first_seen:
                first_seen[cert].setdefault(version, day)

    current = _parse_readme_versions(fetch_raw(f"{CURRICULUM_CONTENTS}README.md"))
    history = {}
    for cert in CERTS:
        if cert not in current:
            log_error(f"curriculum-readme-{cert}",
                      "No exam version found in the curriculum root README")
        history[cert] = sorted(
            ((v, day) for v, day in first_seen[cert].items()
             if cert not in current or _version_key(v) <= _version_key(current[cert])),
            key=lambda entry: _version_key(entry[0]))
    return history


def _publication_date(cert, previous, labelled):
    """Date a curriculum replaced the `previous` version's.

    Publishing a version archives the previous PDF and updates the README
    label. Normally both happen at once; if one was forgotten and followed
    later, the first one counts. The PDF itself is no evidence: when the
    curriculum is unchanged, replacing it leaves no commit.
    """
    path = ARCHIVED_CURRICULUM.format(cert=cert, v=previous)
    commits = fetch_json(f"{CURRICULUM_COMMITS}?path={quote(path)}")
    validate_commits(commits)
    dates, _ = _parse_commit_dates(commits)
    return min([labelled, *dates])


def _cert_switch_from_readme(cert, minor, versioned=None):
    """Switch info for a version published as <EXAM>_Curriculum.pdf.

    versioned: info found under the versioned file name. It keeps its switch
    date; only revisions made after the file was renamed are added.
    Returns the same dict as cert_switch_date, or `versioned`.
    """
    history = _curriculum_history(cert)
    index = [v for v, _ in history].index(minor) if minor in dict(history) else None
    if index is None or (index == 0 and not versioned):
        return versioned
    start = history[index][1]
    if index > 0:
        start = _publication_date(cert, history[index - 1][0], start)
    end = date.max
    if index + 1 < len(history):
        end = _publication_date(cert, minor, history[index + 1][1])

    filename = CURRENT_CURRICULUM.format(cert=cert)
    commits = fetch_json(f"{CURRICULUM_COMMITS}?path={quote(filename)}")
    validate_commits(commits)
    pdfs = list(zip(*_parse_commit_dates(commits)))
    revisions = [(day, sha) for day, sha in pdfs
                 if start + SWITCH_GRACE < day < end - SWITCH_GRACE]
    initial = [(day, sha) for day, sha in pdfs if day <= start + SWITCH_GRACE][:1]
    if versioned and not revisions:
        return versioned
    switch = versioned["switch_date"] if versioned else start
    live = revisions + initial
    return {
        "switch_date": switch,
        "last_updated": revisions[0][0] if revisions else switch,
        "commit_count": len(revisions) + 1,
        "filename": filename,
        "first_sha": live[-1][1] if live else None,
        "latest_sha": live[0][1] if live else None,
        "commit_dates": [day for day, _ in live],
        "commit_shas": [sha for _, sha in live],
    }


def cert_switch_date(cert, minor):
    """Get cert switch info. Primary: commits by versioned filename (up to
    v1.37) or root README label. Fallback: list contents + regex.

    Returns dict with switch_date, last_updated, commit_count, filename,
    first_sha, latest_sha, commit_dates, commit_shas — or None.
    """
    result = _cert_switch_from_patterns(cert, minor)
    result = _cert_switch_from_readme(cert, minor, result)
    if result:
        return result

    # Fallback: list repo contents, regex match, then get commits
    try:
        return _cert_switch_from_contents(cert, minor)
    except Exception as e:
        log_error(f"cert-switch-{cert}-{minor}-fallback", e)

    return None


def _cert_switch_from_patterns(cert, minor):
    """Try known filename patterns to find the cert switch commit.

    An unknown path returns an empty list, so a network error here is a real
    failure. It propagates (exit 2): treating it as "no such file" would
    publish a table with a missing switch.

    Returns dict with switch_date, last_updated, commit_count, filename,
    first_sha, latest_sha, commit_dates, commit_shas — or None.
    """
    for pattern in CERT_FILE_PATTERNS[cert]:
        filename = pattern.format(v=minor)
        url = f"{CURRICULUM_COMMITS}?path={quote(filename)}"
        try:
            commits = fetch_json(url)
            if commits:
                return _switch_info(filename, commits)
        except (KeyError, IndexError, ValueError):
            continue
    return None


def _cert_switch_from_contents(cert, minor):
    """Fallback: list repo contents, find file by regex, get its first commit.

    Returns dict with switch_date, last_updated, commit_count, filename,
    first_sha, latest_sha, commit_dates, commit_shas — or None.
    """
    contents = fetch_json(CURRICULUM_CONTENTS)
    if not isinstance(contents, list):
        return None
    # Match any file with cert name and version
    pattern = re.compile(rf"{cert}.*?{re.escape(minor)}\.pdf", re.I)
    for f in contents:
        name = f.get("name", "")
        if pattern.search(name):
            url = f"{CURRICULUM_COMMITS}?path={quote(name)}"
            commits = fetch_json(url)
            if commits:
                return _switch_info(name, commits)
    return None


def next_release_date(minor):
    """Get next K8s GA date. Primary: table format. Fallback: bullet format, estimation."""
    url = SIG_RELEASE_README.format(minor)
    try:
        readme = fetch_raw(url)
    except (URLError, KeyError) as e:
        if isinstance(e, HTTPError) and e.code == 404:
            # The folder appears 1–3 weeks after the previous GA
            log_warning(f"sig-release-{minor}", "No release schedule published yet")
        else:
            log_error(f"sig-release-{minor}", e)
        return None

    # Primary: table row — "**v1.36.0 released** | ... | Wednesday 22nd April 2026"
    table_pattern = rf"\*\*v{re.escape(minor)}\.0 released\*\*.*?(\d+(?:st|nd|rd|th)\s+\w+\s+\d{{4}})"
    match = re.search(table_pattern, readme)
    if match:
        return _parse_ordinal_date(match.group(1))

    # Fallback: bullet — "**Wednesday 22nd April 2026**: ... v1.36.0 released"
    bullet_pattern = rf"\*\*\w+\s+(\d+(?:st|nd|rd|th)\s+\w+\s+\d{{4}})\*\*.*?v{re.escape(minor)}\.0 released"
    match = re.search(bullet_pattern, readme)
    if match:
        return _parse_ordinal_date(match.group(1))

    log_error(f"sig-release-{minor}-parse", "No date pattern matched in README")
    return None


def _parse_ordinal_date(raw):
    """Parse '22nd April 2026' into a date object."""
    # Anchor to the digit so month names keep their letters ("August" contains "st")
    cleaned = re.sub(r"(?<=\d)(st|nd|rd|th)\b", "", raw)
    try:
        return datetime.strptime(cleaned, "%d %B %Y").date()
    except ValueError as e:
        log_error("ordinal-date-parse", e)
        return None


# --- Cross-validation (Tactic E) ---

def _version_key(v):
    """Convert version string to sortable tuple for comparison."""
    return tuple(int(x) for x in v.split("."))


def fetch_faq_versions():
    """Fetch current exam versions from Linux Foundation FAQ page (Tactic E).

    Parses the FAQ page for patterns like:
        "CKA exam environment is currently running Kubernetes v1.35"

    Returns {cert: version_str} or None on failure.
    """
    try:
        req = Request(LF_FAQ_URL, headers={"User-Agent": UA})
        html = _download(req).decode()
    except Exception:
        return None

    text = re.sub(r'<[^>]+>', ' ', html)
    versions = {}
    for cert in CERTS:
        m = re.search(
            rf'The\s+{cert}\s+exam\s+environment\s+is\s+currently\s+'
            rf'running\s+Kubernetes\s+v(\d+\.\d+)', text)
        if m:
            versions[cert] = m.group(1)
    return versions if versions else None


def _load_prev_tracker():
    """Load the previous run's tracker.json for persisted state. Returns dict."""
    try:
        with open("tracker.json") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _faq_override(cert, commits_ver, faq_versions, prev_tracker, today):
    """Decide whether the LF FAQ supersedes the commit-derived version.

    The FAQ is authoritative for the version an exam currently runs on. When
    it is ahead of the curriculum commits (e.g. CKS v1.35, for which CNCF
    never published a PDF), the switch is real but has no commit to date it
    by: the first run records today as the estimated date, and later runs
    reuse that date from the previous tracker.json so the condition is
    expected state, not a repeated warning. (The persisted faq_confirmed
    date in tracker.json can be hand-corrected; it round-trips unchanged.)

    Returns (version, confirmed_date) or None.
    """
    prev_cert = prev_tracker.get(cert)
    if not isinstance(prev_cert, dict):
        prev_cert = {}

    faq_ver = (faq_versions or {}).get(cert)
    if not faq_ver and prev_cert.get("faq_confirmed"):
        # FAQ unreachable — trust the persisted confirmation
        faq_ver = prev_cert.get("version")
    if not faq_ver or not commits_ver or faq_ver == commits_ver:
        return None

    if _version_key(faq_ver) < _version_key(commits_ver):
        log_warning(f"faq-mismatch-{cert}",
                    f"Commits show v{commits_ver} but FAQ says v{faq_ver}; "
                    f"possible pre-staging")
        return None

    if prev_cert.get("version") == faq_ver and prev_cert.get("faq_confirmed"):
        try:
            return faq_ver, date.fromisoformat(str(prev_cert["faq_confirmed"]))
        except ValueError:
            pass  # corrupt date — fall through to re-confirm today

    log_warning(f"faq-override-{cert}",
                f"FAQ says v{faq_ver} but commits show v{commits_ver}; "
                f"using FAQ version with {today.isoformat()} as switch date")
    return faq_ver, today


def _saved_faq_switches(cert, prev_tracker):
    """FAQ-derived switch dates kept in tracker.json: {version: date}."""
    prev_cert = prev_tracker.get(cert)
    saved = prev_cert.get("faq_switches") if isinstance(prev_cert, dict) else None
    dates = {}
    for version, day in (saved.items() if isinstance(saved, dict) else ()):
        try:
            dates[version] = date.fromisoformat(str(day))
        except ValueError:
            log_warning(f"faq-switches-{cert}", f"Ignoring invalid date for v{version}: {day}")
    return dates


# --- Prediction ---

def nearest_weekday(target, weekday):
    """Return the date nearest to target that falls on the given weekday (0=Mon..6=Sun)."""
    diff = (weekday - target.weekday()) % 7
    if diff > 3:
        diff -= 7
    return target + timedelta(days=diff)


def predict_switch(ga_date, deltas, switch_dates):
    """Predict switch date: GA + avg lag, snapped to most frequent weekday."""
    avg_lag = round(sum(deltas) / len(deltas))
    weekdays = Counter(d.weekday() for d in switch_dates)
    most_common_day = weekdays.most_common(1)[0][0]
    raw = ga_date + timedelta(days=avg_lag)
    return nearest_weekday(raw, most_common_day), avg_lag, most_common_day


def filter_outliers(recent, reference, sigma=OUTLIER_SIGMA):
    """Filter recent deltas using Gaussian bounds from reference deltas.

    With n=4 (PREDICTION_WINDOW), the max z-score of any point in its own
    sample is only √3 ≈ 1.73, so a 2σ threshold against the same 4 values
    would never trigger. Bounds are computed from the larger HISTORICAL
    reference set (n=6–7) where 2σ is meaningful.
    """
    if len(reference) < 3:
        return recent
    mu = sum(reference) / len(reference)
    var = sum((x - mu) ** 2 for x in reference) / len(reference)
    std = var ** 0.5
    if std == 0:
        return recent
    lo = mu - sigma * std
    hi = mu + sigma * std
    filtered = [d for d in recent if lo <= d <= hi]
    return filtered if filtered else recent


# --- Table building ---

def build_cert_data(cert, all_versions, next_minor, next_ga, today):
    """Collect switch dates and compute predictions for one cert.

    Returns (rows, avg_lag, day_name, revision_info, basis) where each row is:
        (minor, ga, switch, supported, ga_predicted, sw_predicted)
    and revision_info is {version: switch_info_dict} for versions with
    mid-version curriculum revisions (moves and removals are dropped by
    _switch_info).
    """
    # Pre-fetch switch dates for next_minor and historical versions concurrently
    versions_to_fetch = [next_minor] + [v["cycle"] for v in all_versions[:HISTORICAL]]
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda m: cert_switch_date(cert, m), versions_to_fetch))

    hist = []
    revision_info = {}
    for v in all_versions[:HISTORICAL]:
        minor = v["cycle"]
        ga = date.fromisoformat(v["releaseDate"])
        info = cert_switch_date(cert, minor)
        switch = info["switch_date"] if info else None
        if info and info["commit_count"] > 1:
            revision_info[minor] = info
        eol = date.fromisoformat(v["eol"]) if isinstance(v["eol"], str) else None
        supported = eol is None or eol > today
        hist.append((minor, ga, switch, supported))

    # A switch right after a skipped version is a one-off catch-up (1.35 → 1.37
    # came unusually soon after GA), not a normal lag: keep it out of the average
    # (skipped = no switch between two switches; a gap at the bottom is
    # missing data, not a skip)
    catch_up = {hist[i][0] for i in range(len(hist) - 1)
                if hist[i][2] and not hist[i + 1][2]
                and any(h[2] for h in hist[i + 2:])}
    lag_data = [(minor, ga, sw) for minor, ga, sw, _ in hist
                if sw and minor not in catch_up]
    all_deltas = [(sw - ga).days for _, ga, sw in lag_data]
    deltas = filter_outliers(all_deltas[:PREDICTION_WINDOW], all_deltas)
    # Prediction basis: the versions whose switches feed the average
    window = [minor for minor, _, _ in lag_data[:PREDICTION_WINDOW]]
    basis = f"v{window[-1]}–v{window[0]}" if window else None
    # Weekday vote uses ALL historical switches
    all_switch_dates = [sw for _, _, sw, _ in hist if sw]

    # Next version
    next_info = cert_switch_date(cert, next_minor)
    next_switch = next_info["switch_date"] if next_info else None
    if next_info and next_info["commit_count"] > 1:
        revision_info[next_minor] = next_info
    rows = []
    sw_predicted = False
    if not next_switch and next_ga and deltas:
        next_switch, _, _ = predict_switch(next_ga, deltas, all_switch_dates)
        sw_predicted = True
    rows.append((next_minor, next_ga, next_switch, True, True, sw_predicted))
    newer_switched = next_switch is not None and not sw_predicted

    # Historical — predict for GA'd versions where cert hasn't switched yet;
    # a version without a switch below a newer switch was skipped: no prediction
    for minor, ga, switch, supported in hist:
        sw_predicted = False
        if switch:
            newer_switched = True
        elif ga <= today and deltas and not newer_switched:
            switch, _, _ = predict_switch(ga, deltas, all_switch_dates)
            sw_predicted = True
        rows.append((minor, ga, switch, supported, False, sw_predicted))

    avg_lag = round(sum(deltas) / len(deltas)) if deltas else 0
    day_name = ""
    if all_switch_dates:
        weekdays = Counter(d.weekday() for d in all_switch_dates)
        common_day = weekdays.most_common(1)[0][0]
        day_name = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][common_day]

    return rows, avg_lag, day_name, revision_info, basis


def format_table(cert, rows, avg_lag, day_name, today, markers=None,
                 basis=None, estimated=None):
    """Format one cert's markdown table. Returns list of lines.

    markers: {version: superscript_char} for topic change footnotes.
    basis: version range feeding the prediction average, e.g. "v1.31–v1.34".
    estimated: versions whose switch date is an estimate (FAQ-derived) —
    shown ~-marked like predictions, but never counted as overdue.
    A version without a switch date between two switched ones (rows are
    newest first) was skipped by the exam and is shown as such.
    """
    lines = []

    has_overdue = any(
        sw_pred and switch and switch < today
        for _, _, switch, _, _, sw_pred in rows
    )

    page = CERT_PAGES.get(cert)
    lines.append(f"### [{cert}]({page})" if page else f"### {cert}")
    lines.append("")

    cert_hdr = f"{cert} Switch"
    h = f"| K8s  | K8s GA      | {cert_hdr:<12}| Day  | Days |"
    s = f"|:-----|:------------|:------------|:----:|:----:|"
    if has_overdue:
        h += " Overdue|"
        s += ":------:|"
    lines.append(h)
    lines.append(s)

    real = [i for i, r in enumerate(rows) if r[2] and not r[5]]
    for i, (minor, ga, switch, supported, ga_pred, sw_pred) in enumerate(rows):
        gp = "~" if ga_pred else ""
        sp = "~" if sw_pred or minor in (estimated or ()) else ""
        eol = "*" if not supported else ""
        marker = (markers or {}).get(minor, "")
        ga_str = f"{gp}{ga.isoformat()}{eol}" if ga else "TBD"
        if switch:
            if marker:
                sw_str = f"{sp}{switch.isoformat()} {marker}"
            else:
                sw_str = f"{sp}{switch.isoformat()}"
            day_str = f"{sp}{switch.strftime('%a')}"
            delta = (switch - ga).days if ga else None
            delta_str = f"{sp}{delta}" if delta is not None else "—"
        else:
            sw_str = "skipped" if real and real[0] < i < real[-1] else "—"
            day_str = ""
            delta_str = "—"
        row = f"| {minor:<4} | {ga_str:<11} | {sw_str:<12}| {day_str:<4} | {delta_str:>4} |"
        if has_overdue:
            if sw_pred and switch and switch < today:
                overdue = (today - switch).days
                row += f" ~{overdue:<5}|"
            else:
                row += "        |"
        lines.append(row)

    lines.append("")
    lines.append(f"~ Predicted: K8s GA + {avg_lag}d avg "
                 f"({basis or f'last {PREDICTION_WINDOW}'}), nearest {day_name}")

    return lines


# --- Curriculum diff (Intent 2: Warn for changes in topics) ---

CURRICULUM_RAW = "https://raw.githubusercontent.com/cncf/curriculum"
CURRICULUM_GITHUB = "https://github.com/cncf/curriculum/blob/main"
MAJOR_DIFF_THRESHOLD = 15  # changed lines — above this, link to PDFs instead
SUPERSCRIPTS = "¹²³⁴⁵⁶⁷⁸⁹"

try:
    import pymupdf as fitz  # PyMuPDF — modern import without deprecation warning
    HAS_FITZ = True
except ImportError:
    try:
        import fitz  # PyMuPDF fallback
        HAS_FITZ = True
    except ImportError:
        HAS_FITZ = False


# --- SHA-keyed diff cache ---
#
# PDF downloads and text diffs are the expensive part of a run, yet their
# inputs are addressed by git blob/commit SHAs and therefore immutable: the
# same SHA pair always diffs to the same result. Caching by SHA pair never
# goes stale and needs no invalidation. Only definitive results are cached;
# transient failures (download errors, missing PyMuPDF) are retried next run.
# root_removed lists curriculum files known to be gone from the repo root: the
# fallback when the root listing fails (see _gone_from_root). readme_versions
# holds the exam versions shown in the curriculum README at each commit SHA.

DIFF_CACHE_FILE = "diff-cache.json"

_diff_cache = None
_diff_cache_dirty = False
_diff_cache_corrupt = False  # unreadable file on disk: never overwrite it
_pdf_needed = False  # a cache miss needed PyMuPDF, which is not installed


def _need_pdf():
    """Record that an uncached PDF diff was skipped for lack of PyMuPDF."""
    global _pdf_needed
    _pdf_needed = True


def _load_diff_cache():
    """Load the diff cache from disk (lazily, once). Returns the cache dict."""
    global _diff_cache, _diff_cache_corrupt
    if _diff_cache is None:
        try:
            with open(DIFF_CACHE_FILE) as f:
                data = json.load(f)
        except FileNotFoundError:
            data = {}
        except (OSError, ValueError) as e:
            data = e
        if not isinstance(data, dict):
            # A hand edit or merge left it unreadable: run without the cache,
            # and keep the file for repair instead of replacing it
            log_error("diff-cache", f"{DIFF_CACHE_FILE} is unreadable "
                      f"({data if isinstance(data, Exception) else type(data).__name__}); "
                      f"running without it, file left untouched")
            _diff_cache_corrupt = True
            data = {}
        pairs = data.get("pairs")
        revisions = data.get("revisions")
        removed = data.get("root_removed")
        readme = data.get("readme_versions")
        _diff_cache = {
            "pairs": pairs if isinstance(pairs, dict) else {},
            "revisions": revisions if isinstance(revisions, dict) else {},
            "root_removed": ([n for n in removed if isinstance(n, str)]
                             if isinstance(removed, list) else []),
            "readme_versions": readme if isinstance(readme, dict) else {},
        }
    return _diff_cache


def _cache_pair(old_sha, new_sha, status, diff_lines):
    """Store a cross-version diff result keyed by its blob SHA pair."""
    global _diff_cache_dirty
    _load_diff_cache()["pairs"][f"{old_sha}:{new_sha}"] = {
        "status": status,
        "diff_lines": diff_lines,
    }
    _diff_cache_dirty = True


def _cache_revision(first_sha, latest_sha, detail):
    """Store a mid-version revision diff summary keyed by its commit SHA pair."""
    global _diff_cache_dirty
    _load_diff_cache()["revisions"][f"{first_sha}:{latest_sha}"] = detail
    _diff_cache_dirty = True


def _cache_readme_versions(sha, versions):
    """Store the exam versions the curriculum README shows at a commit."""
    global _diff_cache_dirty
    _load_diff_cache()["readme_versions"][sha] = versions
    _diff_cache_dirty = True


def _cache_root_removed(filename, removed):
    """Add filename to (removed=True) or drop it from the gone-from-root list."""
    global _diff_cache_dirty
    gone = _load_diff_cache()["root_removed"]
    if removed and filename not in gone:
        gone.append(filename)
        gone.sort()
        _diff_cache_dirty = True
    elif not removed and filename in gone:
        gone.remove(filename)
        _diff_cache_dirty = True


def _write_json_atomic(path, data):
    """Write JSON via a temp file + rename: a crash never leaves half a file."""
    tmp = f"{path}.tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(data, f, indent=2)
            f.write("\n")
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def save_diff_cache():
    """Write the diff cache to disk if it gained entries this run.

    An unreadable cache file is never overwritten, so it can be repaired.
    """
    if _diff_cache_dirty and not _diff_cache_corrupt:
        _write_json_atomic(DIFF_CACHE_FILE, _diff_cache)


def report_pdf_needed():
    """Warn about PDF diffs skipped for lack of PyMuPDF; mark it for CI."""
    if not _pdf_needed:
        return
    log_warning("pymupdf", "uncached curriculum PDF diff skipped: PyMuPDF "
                "is not installed (pip install PyMuPDF)")
    marker = os.environ.get("PDF_NEEDED_MARKER")
    if marker:
        with open(marker, "w") as f:
            f.write("PyMuPDF needed for an uncached PDF diff\n")


def get_curriculum_shas(cert):
    """Get blob SHAs and repo paths for all curriculum versions of a cert.

    The unversioned file in the root is the version the README shows, unless
    that version is already archived: then the README label is outdated.
    Returns {version: (sha, repo_path)}.
    """
    info = {}
    current = None
    try:
        root = fetch_json(CURRICULUM_CONTENTS)
        for f in root:
            ver = _match_cert_version(cert, f.get("name", ""))
            if ver:
                info[ver] = (f["sha"], f["name"])
            elif f.get("name") == CURRENT_CURRICULUM.format(cert=cert):
                current = (f["sha"], f["name"])
    except Exception as e:
        log_error(f"shas-root-{cert}", e)
    try:
        old = fetch_json(f"{CURRICULUM_REPO}/contents/old-versions")
        for f in old:
            ver = _match_cert_version(cert, f.get("name", ""))
            if ver and ver not in info:
                info[ver] = (f["sha"], f"old-versions/{f['name']}")
    except Exception as e:
        log_error(f"shas-old-{cert}", e)
    history = _curriculum_history(cert) if current else []
    if history:
        info.setdefault(history[-1][0], current)
    return info


def _match_cert_version(cert, filename):
    """Extract version from a curriculum filename if it matches the cert."""
    # Match cert prefix followed by underscore or space (not another letter)
    if not re.match(rf"^{cert}[_ ]", filename.upper()):
        return None
    m = re.search(r"v?(\d+\.\d+)(?:\.\d+)?\.pdf$", filename, re.I)
    return m.group(1) if m else None


def download_pdf(path, ref="main"):
    """Download a curriculum PDF by repo path, at a branch or commit SHA.

    Returns path to temp file or None.
    """
    import tempfile
    req = Request(f"{CURRICULUM_RAW}/{ref}/{quote(path)}", headers={"User-Agent": UA})
    try:
        content = _download(req)
    except Exception:
        return None
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as tmp:
        tmp.write(content)
    return tmp.name


def extract_pdf_text(path):
    """Extract text from a PDF using PyMuPDF. Returns list of lines."""
    doc = fitz.open(path)
    lines = []
    for page in doc:
        text = page.get_text("text")
        for line in text.splitlines():
            stripped = line.strip()
            if stripped:
                lines.append(stripped)
    doc.close()
    return lines


def diff_curricula(cert, versions, since=None):
    """Compare each version of a cert's curriculum with the previous one.

    versions: oldest first. Versions without a PDF (skipped by the exam, or
    never published) are passed over: v1.37 is compared with v1.35.
    since: oldest version to report on; older ones only serve as "previous".

    Returns (results, file_info) where:
    - results: list of (old_ver, new_ver, status, diff_lines)
      status: "identical", "changed", "changed-no-detail"
    - file_info: {version: (sha, repo_path)}
    """
    import difflib
    import os

    file_info = get_curriculum_shas(cert)
    results = []

    published = [v for v in versions if v in file_info]
    for old_ver, new_ver in zip(published, published[1:]):
        if since and _version_key(new_ver) < _version_key(since):
            continue
        old_entry, new_entry = file_info[old_ver], file_info[new_ver]

        # Method 6: fast binary comparison via blob SHA
        if old_entry[0] == new_entry[0]:
            results.append((old_ver, new_ver, "identical", []))
            continue

        # SHAs differ — cached result from an earlier run?
        cached = _load_diff_cache()["pairs"].get(f"{old_entry[0]}:{new_entry[0]}")
        if cached is not None:
            results.append((old_ver, new_ver,
                            cached["status"], cached.get("diff_lines", [])))
            continue

        # Not cached — try Method 2: download + PyMuPDF text diff
        if not HAS_FITZ:
            _need_pdf()
            results.append((old_ver, new_ver, "changed-no-detail", []))
            continue

        old_path = download_pdf(old_entry[1])
        new_path = download_pdf(new_entry[1])

        if not old_path or not new_path:
            results.append((old_ver, new_ver, "changed-no-detail", []))
            for p in (old_path, new_path):
                if p:
                    os.unlink(p)
            continue

        try:
            old_lines = extract_pdf_text(old_path)
            new_lines = extract_pdf_text(new_path)
            diff = list(difflib.unified_diff(
                old_lines, new_lines,
                fromfile=f"v{old_ver}", tofile=f"v{new_ver}",
                lineterm="",
            ))
            status = "changed" if diff else "identical"
            _cache_pair(old_entry[0], new_entry[0], status, diff)
            results.append((old_ver, new_ver, status, diff))
        except Exception as e:
            results.append((old_ver, new_ver, "changed-no-detail", [str(e)]))
        finally:
            os.unlink(old_path)
            os.unlink(new_path)

    return results, file_info


def _count_changes(diff_lines):
    """Count changed lines in a unified diff (excluding headers)."""
    return sum(1 for l in diff_lines
               if l.startswith(('+', '-')) and not l.startswith(('+++', '---')))


def _extract_topic_changes(diff_lines):
    """Extract added/removed topic items from a small diff."""
    added, removed = [], []
    for line in diff_lines:
        if line.startswith(('+++', '---', '@@')):
            continue
        if not line.startswith(('+', '-')):
            continue
        if '•' not in line:
            continue
        topic = line[1:].strip().lstrip('•\t ')
        if topic:
            (added if line[0] == '+' else removed).append(topic)
    return added, removed


_BOILERPLATE_RE = re.compile(
    r'Cloud native computing|https?://|©|[Cc]opyright|'
    r'Important Instructions|Linux Foundation|'
    r'These Certification Exam|Curriculum|'
    r'\d+\s*%\s*-|Certified Kubernetes',
    re.I
)


def _fix_ligatures(text):
    """Replace common PDF ligature characters with plain ASCII."""
    return (text
            .replace('\ufb01', 'fi')
            .replace('\ufb02', 'fl')
            .replace('\ufb00', 'ff')
            .replace('\ufb03', 'ffi')
            .replace('\ufb04', 'ffl'))


def _normalize_topics(lines):
    """Extract bullet-point topics from PDF text lines as a set.

    Joins continuation lines, fixes ligatures, and stops at boilerplate.
    """
    topics = set()
    current = None
    for line in lines:
        line = _fix_ligatures(line.strip())
        if not line:
            continue
        if _BOILERPLATE_RE.search(line):
            if current is not None:
                topics.add(current)
                current = None
            continue
        if '•' in line:
            if current is not None:
                topics.add(current)
            current = line.split('•', 1)[1].strip()
        elif current is not None:
            current = current + ' ' + line
    if current is not None:
        topics.add(current)
    return topics


def _diff_revision(info):
    """Diff initial vs latest PDF of a mid-version revision.

    Uses set-based topic comparison to ignore reformatting noise.
    Downloads PDFs at the first and latest commit SHAs, extracts topics,
    and compares as sets. Returns a change summary string or None.
    """
    key = f"{info['first_sha']}:{info['latest_sha']}"
    if key in CURATED_FOOTNOTES:
        return CURATED_FOOTNOTES[key]
    revisions = _load_diff_cache()["revisions"]
    if key in revisions:
        return revisions[key]

    if not HAS_FITZ:
        _need_pdf()
        return None

    import os

    old_path = download_pdf(info["filename"], info["first_sha"])
    new_path = download_pdf(info["filename"], info["latest_sha"])

    if not old_path or not new_path:
        for p in (old_path, new_path):
            if p:
                os.unlink(p)
        return None

    try:
        old_topics = _normalize_topics(extract_pdf_text(old_path))
        new_topics = _normalize_topics(extract_pdf_text(new_path))

        added = new_topics - old_topics
        removed = old_topics - new_topics

        if not added and not removed:
            detail = None
        else:
            parts = ([f"Removed: {t}" for t in sorted(removed)]
                     + [f"Added: {t}" for t in sorted(added)])
            detail = " · ".join(parts)
        _cache_revision(info["first_sha"], info["latest_sha"], detail)
        return detail
    except Exception:
        return None
    finally:
        os.unlink(old_path)
        os.unlink(new_path)


def _pdf_link(file_info, version):
    """Construct GitHub URL for a curriculum PDF."""
    entry = file_info.get(version)
    if not entry:
        return None
    return f"{CURRICULUM_GITHUB}/{quote(entry[1])}"


def build_topic_footnotes(cert, diffs, file_info, row_order, start=0,
                          revision_info=None, estimated=None):
    """Build superscript footnotes for topic changes, mid-version revisions
    and FAQ-estimated switch dates.

    Footnotes are numbered in table order (top to bottom); within one row:
    topic change, then revision, then FAQ estimate.

    Returns (markers, footnotes, n) where:
    - markers: {version: superscript_chars} for versions with footnotes
    - footnotes: list of footnote lines in table order
    - n: next available footnote number (for global numbering across certs)
    """
    # Map new_ver to its diff entry (only changed ones)
    change_map = {}
    for old_ver, new_ver, status, diff_lines in diffs:
        if status != "identical":
            change_map[new_ver] = (old_ver, new_ver, status, diff_lines)

    entries = []  # (row index, kind, version, footnote text without superscript)

    for row, ver in enumerate(row_order):
        if ver not in change_map:
            continue
        old_ver, new_ver, status, diff_lines = change_map[ver]
        old_url = _pdf_link(file_info, old_ver)
        new_url = _pdf_link(file_info, new_ver)

        is_major = (status == "changed-no-detail"
                    or _count_changes(diff_lines) > MAJOR_DIFF_THRESHOLD)

        curated = None
        if file_info.get(old_ver) and file_info.get(new_ver):
            curated = CURATED_FOOTNOTES.get(
                f"{file_info[old_ver][0]}:{file_info[new_ver][0]}")

        if curated:
            links = (f"[v{old_ver} curriculum]({old_url}) · "
                     f"[v{new_ver} curriculum]({new_url})")
            text = f"v{old_ver} → v{new_ver}: " + curated.replace("{links}", links)
        elif is_major:
            if old_url and new_url:
                text = (f"v{old_ver} → v{new_ver} topics changed: "
                        f"[v{old_ver} curriculum]({old_url}) · "
                        f"[v{new_ver} curriculum]({new_url})")
            else:
                text = f"v{old_ver} → v{new_ver}: topics changed"
        else:
            added, removed = _extract_topic_changes(diff_lines)
            if added or removed:
                parts = ([f"Removed: {t}" for t in removed]
                         + [f"Added: {t}" for t in added])
                text = f"v{old_ver} → v{new_ver} topics changed: " + " · ".join(parts)
            else:
                text = f"v{old_ver} → v{new_ver}: minor formatting changes"
        entries.append((row, 0, ver, text))

    # Mid-version revision footnotes
    for row, ver in enumerate(row_order):
        if not revision_info or ver not in revision_info:
            continue
        info = revision_info[ver]
        detail = _diff_revision(info)
        base = f"v{ver} curriculum revised {info['last_updated'].isoformat()}"
        if detail:
            text = f"{base}: {detail}"
        else:
            initial_url = (f"https://github.com/cncf/curriculum/blob/"
                           f"{info['first_sha']}/{quote(info['filename'])}")
            revised_url = (f"https://github.com/cncf/curriculum/blob/"
                           f"{info['latest_sha']}/{quote(info['filename'])}")
            text = f"{base}: [initial]({initial_url}) · [revised]({revised_url})"
        entries.append((row, 1, ver, text))

    # Switch dates estimated via the LF FAQ (no curriculum PDF); the note gives
    # the evidence: FAQ_SWITCHES text, or "first seen <date>" for a live estimate
    notes = estimated if isinstance(estimated, dict) else dict.fromkeys(estimated or ())
    for row, ver in enumerate(row_order):
        if ver in notes:
            note = notes[ver]
            entries.append((row, 2, ver,
                            f"v{ver} switch date estimated via "
                            f"[FAQ CKA, CKAD & CKS]({LF_FAQ_ANCHOR})"
                            + (f": {note}" if note else "")))

    markers = {}
    footnotes = []
    n = start
    for _, _, ver, text in sorted(entries, key=lambda e: (e[0], e[1])):
        sup = SUPERSCRIPTS[n] if n < len(SUPERSCRIPTS) else f"[{n + 1}]"
        markers[ver] = markers.get(ver, "") + sup
        footnotes.append(f"{sup} {text}")
        n += 1

    return markers, footnotes, n


def format_diff_output(cert, diffs):
    """Format detailed curriculum diffs as markdown (for --diff flag)."""
    lines = [f"## {cert} Curriculum Changes", ""]
    for old_ver, new_ver, status, diff_lines in diffs:
        lines.append(f"### v{old_ver} → v{new_ver}")
        lines.append("")
        if status == "identical":
            lines.append("No topic changes (identical curriculum)")
        elif status == "changed-no-detail":
            msg = diff_lines[0] if diff_lines else "PDF not available"
            lines.append(f"*{msg}*")
        elif status == "changed":
            lines.append("```diff")
            lines.extend(diff_lines)
            lines.append("```")
        lines.append("")
    return lines


def generate_diff(cert, versions):
    """Generate detailed curriculum diff markdown for a cert. Returns string."""
    diffs, _ = diff_curricula(cert, versions)
    lines = format_diff_output(cert, diffs)
    return "\n".join(lines) + "\n"


# --- Main ---

def generate(today=None):
    """Generate the markdown output. Returns (output_string, exit_code, tracker_data)."""
    if today is None:
        today = date.today()

    all_versions = released_versions()
    if not all_versions:
        return None, 2, None

    latest = all_versions[0]
    major, minor = latest["cycle"].split(".")[:2]
    if major != "1":
        # next_minor below assumes 1.x; a new major would silently add a
        # wrong row, so fail loudly instead (exit 2 opens an issue)
        log_error("version-major",
                  f"Kubernetes v{latest['cycle']} released: the tracker assumes "
                  f"major version 1; update the next-version logic")
        return None, 2, None
    latest_minor = int(minor)
    next_minor = f"1.{latest_minor + 1}"
    next_ga = next_release_date(next_minor)

    # Versions for curriculum diff (oldest first): all of them, so the oldest
    # row in the table can be compared with a version that is no longer shown
    diff_versions = [v["cycle"] for v in reversed(all_versions)]
    oldest_shown = all_versions[:HISTORICAL][-1]["cycle"]

    # Tactic E inputs: FAQ versions and the previous run's persisted state,
    # needed before the cert loop so FAQ-confirmed switches show in the tables
    faq_versions = fetch_faq_versions()
    prev_tracker = _load_prev_tracker()

    lines = [
        "# Historical exam dates CKA, CKAD & CKS",
        "",
        "Helps prepare for a Kubernetes exam by estimating when an exam "
        "will switch to a new Kubernetes version.",
        "",
        f"Current exam versions can be found in [FAQ CKA, CKAD & CKS]({LF_FAQ_ANCHOR})",
        "",
    ]
    certs_with_data = 0
    footnote_num = 0
    tracker_data = {"updated": today.isoformat()}
    for cert in CERTS:
        rows, avg_lag, day_name, revision_info, basis = build_cert_data(cert, all_versions, next_minor, next_ga, today)
        # Check if we got any actual switch data
        actual_switches = sum(1 for _, _, sw, _, _, sp in rows if sw and not sp)
        if actual_switches > 0:
            certs_with_data += 1

        # Intent 3: current version and overdue state from commit data
        current_version = None
        overdue = False
        for minor, ga, switch, supported, ga_pred, sw_pred in rows:
            if switch and not sw_pred:
                current_version = minor
                break
            if sw_pred and switch and switch < today:
                overdue = True

        # Tactic E: FAQ may supersede commit data (confirmation persists
        # across runs via tracker.json, so this is expected state, not an error)
        faq_confirmed = None
        estimated = {}  # version -> footnote note with the evidence
        faq_switches = _saved_faq_switches(cert, prev_tracker)
        override = _faq_override(cert, current_version, faq_versions, prev_tracker, today)
        if override:
            current_version, faq_confirmed = override
            faq_switches[current_version] = faq_confirmed
            overdue = False
            estimated[current_version] = f"first seen {faq_confirmed.isoformat()}"
            rows = [
                (minor, ga,
                 faq_confirmed if minor == current_version else switch,
                 supported, ga_pred,
                 False if minor == current_version else sw_pred)
                for minor, ga, switch, supported, ga_pred, sw_pred in rows
            ]
            # The exam is past the versions below: no prediction for those
            rows = [
                (minor, ga, None, supported, ga_pred, False)
                if sw_pred and _version_key(minor) < _version_key(current_version)
                else (minor, ga, switch, supported, ga_pred, sw_pred)
                for minor, ga, switch, supported, ga_pred, sw_pred in rows
            ]

        # Past FAQ-only switches: fixed estimated date instead of "skipped"
        known = {version: (day, f"first seen {day.isoformat()}")
                 for version, day in faq_switches.items()}
        known.update(FAQ_SWITCHES.get(cert, {}))
        patched = []
        for minor, ga, switch, supported, ga_pred, sw_pred in rows:
            if minor in known and switch is None:
                switch, estimated[minor] = known[minor]
            patched.append((minor, ga, switch, supported, ga_pred, sw_pred))
        rows = patched

        # Intent 2: topic changes
        diffs, file_info = diff_curricula(cert, diff_versions, since=oldest_shown)
        row_order = [r[0] for r in rows]
        markers, footnotes, footnote_num = build_topic_footnotes(
            cert, diffs, file_info, row_order, footnote_num, revision_info,
            estimated)

        # topics_changed: cross-version diff (separate from mid-version revision)
        topics_changed = False
        if current_version:
            for old_ver, new_ver, status, _ in diffs:
                if new_ver == current_version and status != "identical":
                    topics_changed = True
                    break

        # curriculum_revised: mid-version update (current version only)
        current_revised = False
        current_revision_date = None
        if current_version and current_version in revision_info:
            current_revised = True
            current_revision_date = revision_info[current_version]["last_updated"].isoformat()

        cert_entry = {
            "version": current_version,
            "topics_changed": topics_changed,
            "curriculum_revised": current_revised,
            "revision_date": current_revision_date,
            "overdue": overdue,
        }
        if faq_confirmed:
            cert_entry["faq_confirmed"] = faq_confirmed.isoformat()
        if faq_switches:
            cert_entry["faq_switches"] = {
                version: day.isoformat() for version, day in faq_switches.items()}

        for key, days in (("version_in_1w", 7), ("version_in_2w", 14), ("version_in_1m", 30)):
            horizon = today + timedelta(days=days)
            predicted_ver = current_version
            for minor, ga, switch, supported, ga_pred, sw_pred in rows:
                if switch and switch <= horizon:
                    predicted_ver = minor
                    break
            cert_entry[key] = predicted_ver

        tracker_data[cert] = cert_entry

        lines.extend(format_table(cert, rows, avg_lag, day_name, today, markers,
                                  basis=basis, estimated=estimated))
        if footnotes:
            lines[-1] += "<br>"
            for fn in footnotes[:-1]:
                lines.append(fn + "<br>")
            lines.append(footnotes[-1])
        lines.append("")

    if certs_with_data == 0:
        log_error("output", "No actual cert switch data found for any cert")
        return None, 2, None

    lines.append("\\* EOL (end of life)")
    lines.append("")

    output = "\n".join(lines) + "\n"

    # Exit code: 0=ok, 1=degraded (some errors but output is usable)
    exit_code = 1 if _errors else 0
    return output, exit_code, tracker_data


def main():
    if "--diff" in sys.argv:
        certs = [a for a in sys.argv[1:] if a != "--diff" and a in CERTS]
        if not certs:
            certs = list(CERTS)

        all_versions = released_versions()
        if not all_versions:
            print("FATAL: Could not fetch K8s versions", file=sys.stderr)
            sys.exit(2)

        versions = [v["cycle"] for v in reversed(all_versions)]
        oldest_shown = all_versions[:HISTORICAL][-1]["cycle"]

        lines = []
        for cert in certs:
            diffs, _ = diff_curricula(cert, versions, since=oldest_shown)
            lines.extend(format_diff_output(cert, diffs))

        print("\n".join(lines), end="")
        report_pdf_needed()
        save_diff_cache()
        sys.exit(1 if _errors else 0)

    output, exit_code, tracker_data = generate()
    report_pdf_needed()

    if _warnings:
        print(f"\n--- Warnings ({len(_warnings)}) ---", file=sys.stderr)
        for w in _warnings:
            print(f"  [{w['source']}] {w['message']}", file=sys.stderr)

    if _errors:
        print(f"\n--- Errors ({len(_errors)}) ---", file=sys.stderr)
        for e in _errors:
            print(f"  [{e['source']}] {e['message']}", file=sys.stderr)

    if output:
        print(output, end="")
    else:
        print("FATAL: Could not generate output", file=sys.stderr)

    if tracker_data:
        _write_json_atomic("tracker.json", tracker_data)

    save_diff_cache()
    sys.exit(exit_code)


def run():
    """main(), with any uncaught exception mapped to exit 2 (critical).

    Python exits 1 on a crash, which CI reads as "degraded" and commits.
    """
    try:
        main()
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:
        import traceback
        traceback.print_exc()
        print("FATAL: unexpected exception", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    run()
