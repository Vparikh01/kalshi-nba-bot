"""Guards against source files silently excluded by .gitignore (src/knba/data/ was once
ignored by an unanchored `data/` rule, so it never reached CI or the VM)."""

import shutil
import subprocess

import pytest

from tests.conftest import REPO


@pytest.mark.skipif(
    shutil.which("git") is None or not (REPO / ".git").exists(), reason="needs a git checkout"
)
def test_no_source_file_is_gitignored():
    files = [
        str(p.relative_to(REPO))
        for d in ("src", "tests", "config", "deploy")
        for p in (REPO / d).rglob("*")
        if p.is_file() and "__pycache__" not in p.parts
    ]
    r = subprocess.run(
        ["git", "check-ignore", "--no-index", *files], cwd=REPO, capture_output=True, text=True
    )
    assert r.stdout.strip() == "", f"gitignored source files:\n{r.stdout}"
