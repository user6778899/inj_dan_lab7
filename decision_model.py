import re


GRADE_PATTERNS = (
    ("lead", re.compile(
        r"\b(?:tech(?:nical)?[\s-]+lead|team[\s-]+lead|lead(?:er)?|руководител[ьяи]|ведущ\w*|тим[\s-]?лид\w*|лид\w*)\b",
        re.IGNORECASE,
    )),
    ("senior", re.compile(
        r"\b(?:senior|sr\.?|сеньор\w*|синьор\w*|старш\w*)\b",
        re.IGNORECASE,
    )),
    ("middle", re.compile(
        r"\b(?:middle|mid-level|мидл\w*|средн\w*)\b",
        re.IGNORECASE,
    )),
    ("junior", re.compile(
        r"\b(?:junior|jr\.?|джуниор\w*|джун\w*|младш\w*)\b",
        re.IGNORECASE,
    )),
)

FORMAT_PATTERNS = (
    ("гибрид", re.compile(r"\b(?:гибрид\w*|hybrid)\b", re.IGNORECASE)),
    ("удалённо", re.compile(
        r"\b(?:удал[её]н\w*|дистанционн\w*|remote|work[\s-]+from[\s-]+home)\b",
        re.IGNORECASE,
    )),
    ("офис", re.compile(r"\b(?:офис\w*|office|on[\s-]+site)\b", re.IGNORECASE)),
)


def classify(text: str, description: str = "") -> tuple[str, str]:
    title = (text or "").casefold().replace("ё", "е")
    body = (description or "").casefold().replace("ё", "е")
    normalized = f"{title}\n{body}"
    title_grade = next(
        (name for name, pattern in GRADE_PATTERNS if pattern.search(title)),
        None,
    )
    grade = next(
        (name for name, pattern in GRADE_PATTERNS if pattern.search(normalized)),
        "unknown",
    )
    if title_grade:
        grade = title_grade
    work_format = next(
        (name for name, pattern in FORMAT_PATTERNS if pattern.search(normalized)),
        "не указано",
    )
    return grade, work_format
