"""Tiny HTML/text rendering shared by all result objects."""

from __future__ import annotations

import html
import json
from typing import Any, Iterable, Sequence

_CSS = """
<style>
.dfp{font-family:-apple-system,Segoe UI,Roboto,sans-serif;font-size:13px;color:#1f2328}
.dfp h3{margin:4px 0 8px}.dfp h4{margin:14px 0 6px}
.dfp table{border-collapse:collapse;margin:4px 0}
.dfp td,.dfp th{border:1px solid #d0d7de;padding:3px 8px;text-align:left;vertical-align:top}
.dfp th{background:#f6f8fa}.dfp .num{text-align:right;font-variant-numeric:tabular-nums}
.dfp .b{display:inline-block;padding:2px 10px;border-radius:10px;color:#fff;font-weight:600}
.dfp .pass{background:#1a7f37}.dfp .fail{background:#cf222e}.dfp .warn{background:#9a6700}
.dfp .err{background:#6e7781}.dfp .muted{color:#656d76}
.dfp code{background:#f6f8fa;padding:0 3px;border-radius:3px}
</style>
"""


def esc(v: Any) -> str:
    if v is None:
        return '<span class="muted">null</span>'
    return html.escape(str(v))


def badge(status: str) -> str:
    cls = {"PASS": "pass", "FAIL": "fail", "WARN": "warn"}.get(status, "err")
    return f'<span class="b {cls}">{esc(status)}</span>'


def table(headers: Sequence[str], rows: Iterable[Sequence[Any]], raw_cols: Sequence[int] = ()) -> str:
    out = ["<table><tr>", *(f"<th>{esc(h)}</th>" for h in headers), "</tr>"]
    for r in rows:
        out.append("<tr>")
        for i, v in enumerate(r):
            cls = ' class="num"' if isinstance(v, (int, float)) and not isinstance(v, bool) else ""
            out.append(f"<td{cls}>{v if i in raw_cols else esc(_fmt(v))}</td>")
        out.append("</tr>")
    out.append("</table>")
    return "".join(out)


def page(body: str) -> str:
    return f'{_CSS}<div class="dfp">{body}</div>'


def _fmt(v: Any) -> Any:
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.3f}"
    return v


def show(obj) -> None:
    """Render in a Databricks / Jupyter notebook, else print text."""
    try:
        from IPython import get_ipython

        ip = get_ipython()
        if ip is not None:
            dh = ip.user_ns.get("displayHTML")
            if dh is not None:  # Databricks
                dh(obj.to_html())
                return
            from IPython.display import HTML, display

            display(HTML(obj.to_html()))
            return
    except Exception:
        pass
    print(obj.summary())


def to_json(d: dict) -> str:
    return json.dumps(d, indent=2, default=str)
