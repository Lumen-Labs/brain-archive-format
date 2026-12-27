import re
from pathlib import Path

from brain_archive import Repository

README = Path(__file__).parent.parent / "README.md"


def test_readme_example_creates_a_valid_archive(tmp_path, monkeypatch):
    example = re.search(r"`{3}python\n(.*?)`{3}", README.read_text(), re.S).group(1)
    monkeypatch.chdir(tmp_path)
    exec(example, {})
    target = Repository(tmp_path / "restored")
    root = target.unpack(tmp_path / "history.brain")
    report = target.verify(root)
    assert report["orphan_vectors"] == {"vectors.nodes": 0}
    assert report["streams"].keys() == {"nodes", "vectors.nodes"}
