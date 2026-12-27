"""GIAO-TRINH.md, LY-THUYET.md -> .html (mỗi trang một file, mở offline được, nhúng sẵn code của lab).

  docker compose exec lab python lab/build_html.py
"""
import html
import json
import re
from pathlib import Path

from markdown_it import MarkdownIt

ROOT = Path(__file__).parents[1]
files = {}


def slug(text):  # cùng quy tắc với GitHub để link mục lục trong .md dùng chung được
    return re.sub(r"[^\w\- ]", "", text.lower()).replace(" ", "-")


md = MarkdownIt("commonmark", {"html": True}).enable("table")


def fence(self, tokens, i, options, env):
    lang, code = tokens[i].info.strip(), html.escape(tokens[i].content)
    where = {"powershell": "PowerShell", "bash": "Shell lab", "sql run": "psql"}.get(lang)
    if not where:
        return f"<pre class='plain'><code>{code}</code></pre>"
    return (f"<div class='cmd {lang.split()[0]}'><div class='bar'><span>{where}</span><button type='button' class='copy'>Chép</button></div>"
            f"<pre><code>{code}</code></pre></div>")


def heading_open(self, tokens, i, options, env):
    return f"<{tokens[i].tag} id='{slug(tokens[i + 1].content)}'>"


def link_open(self, tokens, i, options, env):
    href = tokens[i].attrGet("href")
    if href.startswith("#"):
        from urllib.parse import unquote
        return f"<a href='{html.escape(unquote(href))}'>"
    if re.match(r"https?:", href):
        return f"<a href='{html.escape(href)}' target='_blank' rel='noopener'>"
    if href.endswith(".html"):
        return f"<a href='{html.escape(href)}'>"
    files[href] = (ROOT / href).read_text(encoding="utf-8")  # thiếu file thì dừng luôn, không để link chết
    return f"<a class='file' href='#' data-file='{html.escape(href)}'>"


for f in (fence, heading_open, link_open):
    md.add_render_rule(f.__name__, f)

def build(name, short, unit, done_text):
    files.clear()
    title_line, body = (ROOT / f"{name}.md").read_text(encoding="utf-8").split("\n", 1)
    intro, *parts = re.split(r"^## ", body.replace("\n---\n", "\n"), flags=re.M)
    sections, nav = [], []
    for part in parts:
        head = part.split("\n", 1)[0].strip()
        sid = slug(head)
        m = re.match(r"(\d+)\. (.+?) \((\d+) phút\)", head)
        if m:
            nav.append(f"<a href='#{sid}' data-block='{m[1]}'><b>{m[1]}</b><span>{html.escape(m[2])}</span><small>{m[3]}′</small></a>")
            done = f"<label class='done'><input type='checkbox' data-block='{m[1]}'> {done_text} {unit} {m[1]}</label>"
        else:
            nav.append(f"<a class='minor' href='#{sid}'>{html.escape(head)}</a>")
            done = ""
        sections.append(f"<section>{md.render('## ' + part)}{done}</section>")

    page = (ROOT / "lab/template.html").read_text(encoding="utf-8")
    for key, value in {
        "TITLE": html.escape(title_line.lstrip("# ")), "SHORT": short, "UNIT": unit, "DONE": done_text, "KEY": name.lower(),
        "INTRO": md.render(intro), "NAV": "\n".join(nav),
        "BODY": "\n".join(sections).replace("<table>", "<div class='scroll'><table>").replace("</table>", "</table></div>"),
        "FILES": json.dumps(files, ensure_ascii=False).replace("</", "<\\/"),
    }.items():
        page = page.replace("{{" + key + "}}", value)
    (ROOT / f"{name}.html").write_text(page, encoding="utf-8", newline="\n")
    print(f"{name}.html: {len(page) / 1024:.0f}KB, {len(sections)} mục, nhúng {len(files)} file code")


build("GIAO-TRINH", "Data Engineering trong 6 tiếng", "khối", "Đã xong")
build("LY-THUYET", "Lý thuyết Data Engineering", "chương", "Đã đọc")
