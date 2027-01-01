"""Updates the version number in the ArcGIS Online item description.

ArcGIS Online stores the description as HTML, usually on one line. Only the
number after "Latest version:" changes; the owner writes everything else.
"""

import re

_VERSION = re.compile(
    r"(Latest version:(?:\s|&nbsp;|</?(?:strong|b|span)\b[^>]*>)*)v?\d+\.\d+\.\d+\b",
    re.IGNORECASE,
)


def set_latest_version(description, version):
    """Return the description with the new version, or None if it has no single version to replace."""
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        raise ValueError(f"Version must look like 0.10.0, not {version!r}")
    description = description or ""
    if len(_VERSION.findall(description)) != 1:
        return None
    return _VERSION.sub(lambda m: f"{m.group(1)}v{version}", description)
