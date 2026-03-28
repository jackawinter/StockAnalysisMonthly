"""
Fetch r/SecurityAnalysis posts and comments from March 4–27, 2026
using the Arctic Shift API (Pushshift replacement).
Filters for stock-specific discussions and saves to combined CSV files ≤ 29 MB.
Posts and comments are written to the same CSV (type column distinguishes them).
"""

import csv
import time
import re
import os
import requests
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SUBREDDIT = "SecurityAnalysis"
START_DATE = datetime(2026, 3, 4, 0, 0, 0, tzinfo=timezone.utc)
END_DATE   = datetime(2026, 3, 27, 23, 59, 59, tzinfo=timezone.utc)

START_TS = int(START_DATE.timestamp())
END_TS   = int(END_DATE.timestamp())

BASE_URL  = "https://arctic-shift.photon-reddit.com/api"
PAGE_SIZE = 100          # max items per request
DELAY     = 1.5          # seconds between requests
MAX_FILE_BYTES = 29 * 1024 * 1024  # 29 MB

OUTPUT_PREFIX = "3.27-SIReport"

# ---------------------------------------------------------------------------
# Stock-discussion filter
# ---------------------------------------------------------------------------
# Common stock-ticker pattern: 1-5 uppercase letters, often preceded by $
TICKER_RE = re.compile(
    r"""
    (?:^|\s|[(\[])       # start of line, whitespace, or bracket
    \$?                   # optional dollar sign
    ([A-Z]{1,5})          # 1-5 uppercase letters (ticker)
    (?=\s|[.,:;!?)'\]]|$) # followed by whitespace, punctuation, or end
    """,
    re.VERBOSE | re.MULTILINE,
)

# Phrases that strongly indicate a stock recommendation / analysis / debate
STOCK_PHRASE_RE = re.compile(
    r"""
    \b(
        buy|sell|short|long|hold|position|target\s+price|price\s+target|
        undervalued|overvalued|valuation|fair\s+value|intrinsic\s+value|
        earnings|revenue|EPS|PE\s+ratio|P/E|market\s+cap|
        analyst|upgrade|downgrade|bullish|bearish|thesis|DD|due\s+diligence|
        invested|investing\s+in|shares\s+of|stock\s+pick|recommend|
        portfolio|dividend|yield|growth\s+stock|value\s+stock|
        initiated|coverage|rating|outperform|underperform|
        calls|puts|options|strike|expiry|
        debt|equity|balance\s+sheet|cash\s+flow|moat|competitive\s+advantage|
        management|CEO|guidance|miss|beat|consensus|estimate|
        analysis|analyze|researched|pitch|short\s+thesis|long\s+thesis
    )\b
    """,
    re.VERBOSE | re.IGNORECASE,
)

# Known common English words that look like tickers — skip them
FALSE_POSITIVE_TICKERS = {
    "A", "I", "AS", "AT", "BE", "BY", "DO", "GO", "IF", "IN", "IS",
    "IT", "ME", "MY", "NO", "OF", "OK", "ON", "OR", "SO", "TO", "UP",
    "US", "WE", "AN", "AM", "ARE", "ALL", "AND", "BUT", "CAN", "DID",
    "FOR", "HAS", "HAD", "HIM", "HIS", "HOW", "ITS", "LET", "MAY",
    "NEW", "NOT", "NOW", "OLD", "ONE", "OUR", "OUT", "OWN", "SAY",
    "SHE", "THE", "TOO", "TWO", "WAS", "WAY", "WHO", "WHY", "YET",
    "YOU", "YES", "ANY", "FEW", "GOT", "GUY", "HAD", "HER", "HEY",
    "HIGH", "JUST", "KNOW", "LIKE", "LOOK", "MAKE", "MORE", "MUCH",
    "NEED", "OVER", "PAST", "PUTS", "REAL", "SAID", "SAME", "SEEM",
    "SEEN", "SHOW", "SOME", "SUCH", "TAKE", "THAN", "THAT", "THEM",
    "THEN", "THEY", "THIS", "THUS", "TIME", "USED", "VERY", "WANT",
    "WELL", "WENT", "WERE", "WHAT", "WHEN", "WILL", "WITH", "YEAR",
    "YOUR", "BEEN", "BOTH", "COME", "DOES", "DOWN", "EACH", "EVEN",
    "EVER", "FROM", "GIVE", "GOOD", "HAVE", "HELP", "IDEA", "INTO",
    "KEEP", "KIND", "LAST", "LESS", "LONG", "MADE", "MANY", "MEAN",
    "MOST", "MOVE", "MUCH", "MUST", "NEXT", "ONCE", "ONLY", "OPEN",
    "PART", "PLAN", "PLAY", "PUTS", "READ", "REST", "RISK", "ROOM",
    "SELL", "SIDE", "SIGN", "SOLD", "SORT", "STAY", "STOP", "SURE",
    "TALK", "TELL", "TERM", "THUS", "TOLD", "TURN", "TYPE", "UPON",
    "WORK", "ALSO", "AREA", "AWAY", "BACK", "BEST", "CASE", "COST",
    "DATA", "DEAL", "DONE", "DRAW", "DROP", "EASY", "ELSE", "ENDS",
    "FEEL", "FIND", "GETS", "GLAD", "GROW", "HAND", "HEAD", "HEAR",
    "HELD", "HERE", "HOLD", "HOME", "HOPE", "HOUR", "HUGE", "HURT",
    "ABLE", "ADDS", "AGES", "AIMS", "ASKS", "ACTS",
    "ETC", "LOL", "IMO", "IMHO", "TBH", "FYI", "AKA", "ATH", "ATL",
    "CEO", "CFO", "COO", "CTO", "IPO", "ETF", "USA", "GDP", "IRA",
    "LLC", "LTD", "INC", "CO", "PLC", "SA", "SE", "AG",
}


# Broad financial / company-analysis signal — used when no ticker is found
FINANCIAL_TOPIC_RE = re.compile(
    r"""
    \b(
        stock|share|equity|invest|portfolio|fund|market|capital|
        valuation|earnings|revenue|profit|margin|debt|bond|credit|
        dividend|yield|return|growth|value|price|asset|cash|flow|
        balance\s+sheet|income\s+statement|DCF|EBITDA|WACC|FCF|
        analyst|thesis|bull|bear|long|short|trade|sector|industry|
        company|companies|business|firm|corporation|enterprise|
        acquisition|merger|IPO|spin-?off|buyback|leverage|
        macro|economy|interest\s+rate|inflation|recession|
        primer|overview|strategy|analysis|report|research|coverage
    )\b
    """,
    re.VERBOSE | re.IGNORECASE,
)

# Patterns that indicate a meta / off-topic post to skip
META_RE = re.compile(
    r"""
    \b(
        weekly\s+discussion|monthly\s+discussion|mod\s+post|
        announcement|rules|sidebar|welcome|stickied|
        ama\b|ask\s+me\s+anything
    )\b
    """,
    re.VERBOSE | re.IGNORECASE,
)


def is_stock_discussion(title: str, selftext: str, body: str = "") -> bool:
    """Return True if the content appears to recommend, analyze, or debate a stock/company.

    Strategy for r/SecurityAnalysis (a dedicated stock-analysis subreddit):
    1. Skip obvious meta/mod posts.
    2. If an explicit ticker is present AND a stock-phrase matches → keep.
    3. If the title/body contains broad financial-analysis language → keep.
       (Covers link posts with empty selftext and name-based references.)
    """
    combined = f"{title} {selftext} {body}"

    # Drop meta posts
    if META_RE.search(title):
        return False

    # Explicit ticker + stock phrase (strict path)
    tickers = {m.group(1) for m in TICKER_RE.finditer(combined)
               if m.group(1) not in FALSE_POSITIVE_TICKERS}
    if tickers and STOCK_PHRASE_RE.search(combined):
        return True

    # Broad financial-topic signal (catches company-name posts with no ticker)
    return bool(FINANCIAL_TOPIC_RE.search(combined))


# ---------------------------------------------------------------------------
# CSV writer helper — single combined file rolling on size
# ---------------------------------------------------------------------------
# Combined fieldnames: type column first, then all fields
COMBINED_FIELDS = [
    "type",           # "post" or "comment"
    "id",
    "created_utc",
    "created_date",
    "author",
    # post-only fields
    "title",
    "selftext",
    "score",
    "upvote_ratio",
    "num_comments",
    "url",
    "permalink",
    "is_self",
    "link_flair_text",
    # comment-only / shared fields
    "body",
    "link_id",
    "parent_id",
    "post_title",
]


class MultiFileCsvWriter:
    """Writes rows to CSV files, rolling to a new file when size exceeds limit."""

    def __init__(self, prefix: str, fieldnames: list, max_bytes: int = MAX_FILE_BYTES):
        self.prefix = prefix
        self.fieldnames = fieldnames
        self.max_bytes = max_bytes
        self.file_index = 1
        self.current_file = None
        self.current_writer = None
        self.current_path = None
        self._open_new_file()

    def _open_new_file(self):
        if self.current_file:
            self.current_file.close()
        self.current_path = f"{self.prefix}_{self.file_index}.csv"
        self.current_file = open(self.current_path, "w", newline="", encoding="utf-8")
        self.current_writer = csv.DictWriter(
            self.current_file, fieldnames=self.fieldnames, extrasaction="ignore"
        )
        self.current_writer.writeheader()
        self.current_file.flush()
        print(f"  [CSV] Opened {self.current_path}")

    def writerow(self, row: dict):
        self.current_writer.writerow(row)
        self.current_file.flush()
        if os.path.getsize(self.current_path) >= self.max_bytes:
            self.file_index += 1
            self._open_new_file()

    def close(self):
        if self.current_file:
            self.current_file.close()
            self.current_file = None


# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "StockAnalysisMonthly/1.0 (research project)"})


def get_json(url: str, params: dict) -> dict:
    """GET request with basic retry logic."""
    for attempt in range(5):
        try:
            resp = SESSION.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            wait = 2 ** attempt
            print(f"  [WARN] Request failed ({exc}); retrying in {wait}s …")
            time.sleep(wait)
    raise RuntimeError(f"Failed to fetch {url} after 5 attempts")


def fetch_posts() -> list[dict]:
    """Fetch all submissions from the subreddit in the date range."""
    print(f"\n=== Fetching POSTS from r/{SUBREDDIT} ===")
    url = f"{BASE_URL}/posts/search"
    results = []
    after = START_TS

    while True:
        params = {
            "subreddit": SUBREDDIT,
            "after":     after,
            "before":    END_TS,
            "limit":     PAGE_SIZE,
            "sort":      "asc",
            "sort_type": "created_utc",
        }

        data = get_json(url, params)
        items = data.get("data", [])
        if not items:
            break

        results.extend(items)
        print(f"  Fetched {len(items)} posts (total so far: {len(results)})")

        last_ts = items[-1].get("created_utc", END_TS)
        if last_ts >= END_TS or len(items) < PAGE_SIZE:
            break
        after = last_ts
        time.sleep(DELAY)

    return results


def fetch_comments() -> list[dict]:
    """Fetch all comments from the subreddit in the date range."""
    print(f"\n=== Fetching COMMENTS from r/{SUBREDDIT} ===")
    url = f"{BASE_URL}/comments/search"
    results = []
    after = START_TS

    while True:
        params = {
            "subreddit": SUBREDDIT,
            "after":     after,
            "before":    END_TS,
            "limit":     PAGE_SIZE,
            "sort":      "asc",
            "sort_type": "created_utc",
        }

        data = get_json(url, params)
        items = data.get("data", [])
        if not items:
            break

        results.extend(items)
        print(f"  Fetched {len(items)} comments (total so far: {len(results)})")

        last_ts = items[-1].get("created_utc", END_TS)
        if last_ts >= END_TS or len(items) < PAGE_SIZE:
            break
        after = last_ts
        time.sleep(DELAY)

    return results


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def ts_to_date(ts) -> str:
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return ""


def post_to_row(post: dict) -> dict:
    return {
        "type":           "post",
        "id":             post.get("id", ""),
        "created_utc":    post.get("created_utc", ""),
        "created_date":   ts_to_date(post.get("created_utc")),
        "author":         post.get("author", ""),
        "title":          post.get("title", ""),
        "selftext":       post.get("selftext", ""),
        "score":          post.get("score", ""),
        "upvote_ratio":   post.get("upvote_ratio", ""),
        "num_comments":   post.get("num_comments", ""),
        "url":            post.get("url", ""),
        "permalink":      post.get("permalink", ""),
        "is_self":        post.get("is_self", ""),
        "link_flair_text": post.get("link_flair_text", ""),
        "body":           "",
        "link_id":        "",
        "parent_id":      "",
        "post_title":     "",
    }


def comment_to_row(comment: dict) -> dict:
    return {
        "type":           "comment",
        "id":             comment.get("id", ""),
        "created_utc":    comment.get("created_utc", ""),
        "created_date":   ts_to_date(comment.get("created_utc")),
        "author":         comment.get("author", ""),
        "title":          "",
        "selftext":       "",
        "score":          comment.get("score", ""),
        "upvote_ratio":   "",
        "num_comments":   "",
        "url":            "",
        "permalink":      comment.get("permalink", ""),
        "is_self":        "",
        "link_flair_text": "",
        "body":           comment.get("body", ""),
        "link_id":        comment.get("link_id", ""),
        "parent_id":      comment.get("parent_id", ""),
        "post_title":     comment.get("link_title", ""),
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    os.chdir("/home/user/StockAnalysisMonthly")

    writer = MultiFileCsvWriter(OUTPUT_PREFIX, COMBINED_FIELDS)
    total_kept = 0

    # ---- Posts ----
    raw_posts = fetch_posts()
    print(f"\nFiltering {len(raw_posts)} posts for stock discussions …")
    post_kept = 0
    for post in raw_posts:
        title    = post.get("title", "") or ""
        selftext = post.get("selftext", "") or ""
        if is_stock_discussion(title, selftext):
            writer.writerow(post_to_row(post))
            post_kept += 1
    print(f"  Kept {post_kept} / {len(raw_posts)} posts")
    total_kept += post_kept

    time.sleep(DELAY)

    # ---- Comments ----
    raw_comments = fetch_comments()
    print(f"\nFiltering {len(raw_comments)} comments for stock discussions …")
    comment_kept = 0
    for comment in raw_comments:
        body       = comment.get("body", "") or ""
        post_title = comment.get("link_title", "") or ""
        if is_stock_discussion(post_title, body):
            writer.writerow(comment_to_row(comment))
            comment_kept += 1
    print(f"  Kept {comment_kept} / {len(raw_comments)} comments")
    total_kept += comment_kept

    writer.close()

    print(f"\nTotal kept: {total_kept} rows (posts + comments combined)")
    print("\nOutput files:")
    for fname in sorted(f for f in os.listdir(".") if f.startswith(OUTPUT_PREFIX)):
        size_mb = os.path.getsize(fname) / (1024 * 1024)
        print(f"  {fname}  ({size_mb:.2f} MB)")


if __name__ == "__main__":
    main()
