from __future__ import annotations


def normalize_text(value: str) -> str:
    normalized = value.replace("\r\n", "\n").replace("\r", "\n")
    chars: list[str] = []
    for char in normalized:
        if char in {"\n", "\t"} or ord(char) >= 32:
            chars.append(char)
    return "".join(chars).strip()


def truncate_text(value: str, max_chars: int) -> str:
    if len(value) <= max_chars:
        return value

    suffix = "..."
    if max_chars <= len(suffix):
        return value[:max_chars]

    return value[: max_chars - len(suffix)].rstrip() + suffix


def format_relay_text(
    *,
    source_tag: str,
    sender: str,
    body: str,
    max_chars: int,
) -> str:
    sender_clean = normalize_text(sender.replace("\n", " ")) or "unknown"
    body_clean = normalize_text(body) or "(empty)"
    composed = f"[{source_tag}] {sender_clean}: {body_clean}"
    return truncate_text(composed, max_chars)
