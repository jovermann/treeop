import os
import fcntl
import pty
import re
import select
import shutil
import subprocess
import struct
import stat
import termios
import time
import unicodedata
from datetime import datetime
from pathlib import Path
import pytest


def treeop_bin() -> Path:
    root = Path(__file__).resolve().parents[1]
    bin_path = Path(os.environ.get("TREEOP_BIN", root / "treeop"))
    return bin_path


def run_treeop(args, cwd: Path):
    bin_path = treeop_bin()
    if "TREEOP_BIN" not in os.environ:
        subprocess.run(["make"], cwd=cwd, check=True, capture_output=True, text=True)
    if not bin_path.exists():
        subprocess.run(["make"], cwd=cwd, check=True, capture_output=True, text=True)
        if not bin_path.exists():
            raise FileNotFoundError(f"treeop binary not found after make: {bin_path}")
    result = subprocess.run(
        [str(bin_path)] + args,
        cwd=cwd,
        text=True,
        capture_output=True,
        check=True,
    )
    return result.stdout


def run_treeop_result(args, cwd: Path):
    bin_path = treeop_bin()
    if "TREEOP_BIN" not in os.environ:
        subprocess.run(["make"], cwd=cwd, check=True, capture_output=True, text=True)
    if not bin_path.exists():
        subprocess.run(["make"], cwd=cwd, check=True, capture_output=True, text=True)
        if not bin_path.exists():
            raise FileNotFoundError(f"treeop binary not found after make: {bin_path}")
    return subprocess.run(
        [str(bin_path)] + args,
        cwd=cwd,
        text=True,
        capture_output=True,
        check=False,
    )


def run_treeop_pty(args, cwd: Path, input_after_title: bytes, columns: int = 240,
                   on_first_screen=None):
    bin_path = treeop_bin()
    if "TREEOP_BIN" not in os.environ:
        subprocess.run(["make"], cwd=cwd, check=True, capture_output=True, text=True)
    if not bin_path.exists():
        subprocess.run(["make"], cwd=cwd, check=True, capture_output=True, text=True)
        if not bin_path.exists():
            raise FileNotFoundError(f"treeop binary not found after make: {bin_path}")

    master_fd, slave_fd = pty.openpty()
    original_termios = termios.tcgetattr(master_fd)
    fcntl.ioctl(slave_fd, termios.TIOCSWINSZ, struct.pack("HHHH", 24, columns, 0, 0))
    proc = subprocess.Popen(
        [str(bin_path)] + args,
        cwd=cwd,
        stdin=slave_fd,
        stdout=slave_fd,
        stderr=slave_fd,
        close_fds=True,
    )
    os.close(slave_fd)
    out = bytearray()
    sent = False
    deadline = time.time() + 10
    try:
        while time.time() < deadline:
            ready, _, _ = select.select([master_fd], [], [], 0.1)
            if ready:
                try:
                    chunk = os.read(master_fd, 4096)
                except OSError:
                    break
                if not chunk:
                    break
                out.extend(chunk)
                if (not sent) and (b"treeop interactive" in out or b"treeop explore-interactive" in out):
                    if on_first_screen is not None:
                        on_first_screen()
                    os.write(master_fd, input_after_title)
                    sent = True
            if proc.poll() is not None:
                break
        if proc.poll() is None:
            try:
                proc.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise TimeoutError(bytes(out).decode("utf-8", errors="replace"))
        if proc.returncode != 0:
            raise subprocess.CalledProcessError(
                proc.returncode,
                [str(bin_path)] + args,
                output=bytes(out).decode("utf-8", errors="replace"),
            )
        assert termios.tcgetattr(master_fd) == original_termios
        return bytes(out).decode("utf-8", errors="replace")
    finally:
        os.close(master_fd)


def write_file(path: Path, content: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def extract_hash(output: str, filename: str) -> str:
    for line in output.splitlines():
        if line.endswith(filename):
            parts = line.split()
            if len(parts) >= 2:
                return parts[1]
    raise AssertionError(f"hash not found for {filename} in output:\n{output}")


def test_filename_control_characters_are_escaped(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    root_dir = tmp_path / "files"
    root_dir.mkdir()
    filename = "Mäuse-\x1b[31m-red\nname.txt"
    write_file(root_dir / filename, "content")

    out = run_treeop(["--list-files", str(root_dir)], root)

    assert "\x1b" not in out
    assert "Mäuse-\\x1b[31m-red\\nname.txt" in out


@pytest.mark.parametrize("option", ["-X", "--explore-interactive"])
def test_remove_interactive_trash_persistent_undo_and_empty(tmp_path: Path, option: str):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    item = tree / "folder" / "item.txt"
    write_file(item, "discard me")

    out = run_treeop_pty([option, str(tree)], root, b"\033[B\r\033[Bdq")
    assert "TREE EXPLORER" in out
    assert "trash:" in out
    assert not item.exists()
    entries = tree / ".treeop_trash" / "entries"
    assert len(list(entries.iterdir())) == 1

    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"2uq")
    assert "UNDO STACK" in out
    assert "item.txt" in out
    assert item.read_text(encoding="utf-8") == "discard me"
    assert list(entries.iterdir()) == []

    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"\033[Bd3q")
    assert "TRASH EXPLORER" in out
    assert "folder" in out
    assert not (tree / "folder").exists()

    run_treeop_pty(["--explore-interactive", str(tree)], root, b"EEq")
    assert not entries.exists()
    assert not (tree / "folder").exists()


def test_remove_interactive_hidden_sizes_help_and_home_end(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / ".hidden", "x" * 20)
    write_file(tree / "visible.txt", "x" * 10)
    out = run_treeop_pty(["--explore-interactive", str(tree)], root,
                        b"h\033[4~hH\033[H\033[Fdq")
    assert "Return   Same as *" in out
    assert "h        Alias for ?" in out
    assert "d        Delete: move the selected item to its root's .treeop_trash; roots are protected." in out
    assert "d: delete" in out
    assert "d: delete  u: undo  ?: help" not in out
    assert "Path: " in out
    assert out.count("30 bytes") >= 2
    assert "Hidden files hidden (sizes unchanged)" in out
    assert (tree / ".hidden").exists()
    assert not (tree / "visible.txt").exists()


def test_explorer_hides_database_files_by_default_and_a_toggles(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / ".dirdb", "x" * 10)
    write_file(tree / ".treedb", "x" * 20)
    write_file(tree / "visible.txt", "x" * 5)

    initial = run_treeop_pty(["-X", str(tree)], root, b"q")
    assert ".dirdb" not in initial
    assert ".treedb" not in initial
    assert "visible.txt" in initial
    assert "35 bytes" in initial

    shown = run_treeop_pty(["-X", str(tree)], root, b"aq")
    assert ".dirdb" in shown
    assert ".treedb" in shown
    assert "Database files shown" in shown

    toggled = run_treeop_pty(["-X", str(tree)], root, b"aaq")
    final_screen = toggled.rsplit("\x1b[H\x1b[2J", 1)[1]
    assert ".dirdb" not in final_screen
    assert ".treedb" not in final_screen
    assert "Database files hidden" in final_screen


def test_remove_interactive_statistics_and_recursive_return(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "nested" / "deeper" / "big.bin", "x" * 80)
    write_file(tree / "small.txt", "x" * 10)
    write_file(tree / ".hidden" / "secret.txt", "x" * 20)
    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"Hi\033[F i\riq")
    assert "DIRECTORY STATISTICS" in out
    assert re.search(r"TOTAL\s+3 files\s+110 bytes", out)
    assert re.search(r"Hidden files \(subtotal\)\s+1 files\s+20 bytes", out)
    assert re.search(r"\.txt\s+2 files\s+30 bytes", out)
    stats = out.split("DIRECTORY STATISTICS", 1)[1]
    assert stats.index(".bin") < stats.index(".txt")
    # Root started expanded: Return collapses recursively, another Return expands all.
    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"\r\rq")
    assert "big.bin" in out


def test_explorer_delete_keeps_cached_tree_until_refresh(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "remove.txt", "remove")
    later = tree / "added-after-scan.txt"

    out = run_treeop_pty(["-X", str(tree)], root, b"\033[Bdq",
                          on_first_screen=lambda: write_file(later, "later"))
    assert later.exists()
    assert not (tree / "remove.txt").exists()
    assert "added-after-scan.txt" not in out

    later_on_undo = tree / "added-after-undo-scan.txt"
    out = run_treeop_pty(["-X", str(tree)], root, b"uq",
                          on_first_screen=lambda: write_file(later_on_undo, "later"))
    assert (tree / "remove.txt").exists()
    assert later_on_undo.exists()
    assert "added-after-undo-scan.txt" not in out

    out = run_treeop_pty(["-X", str(tree)], root, b"q")
    assert "added-after-scan.txt" in out
    assert "added-after-undo-scan.txt" in out


def test_explorer_rescan_shows_progress_and_external_changes(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    old = tree / "moved-out.txt"
    new = tree / "moved-in.txt"
    write_file(old, "old")

    def change_tree():
        old.unlink()
        write_file(new, "new")

    out = run_treeop_pty(["-X", str(tree)], root, b"Rq", on_first_screen=change_tree)
    final_screen = out.rsplit("\x1b[H\x1b[2J", 1)[1]
    assert "Rescanning [" in out
    assert "100%" in out
    assert "Refreshed" in final_screen
    assert "moved-in.txt" in final_screen
    assert "moved-out.txt" not in final_screen


def test_explorer_lowercase_r_does_not_rescan(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "original.txt", "old")
    added = tree / "added.txt"

    out = run_treeop_pty(["-X", str(tree)], root, b"rq",
                          on_first_screen=lambda: write_file(added, "new"))
    assert added.exists()
    assert "added.txt" not in out
    assert "Rescanning [" not in out


def test_explorer_directory_dates_follow_newest_descendant_file(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    newest = tree / "with-files" / "nested" / "newest.txt"
    older = tree / "with-files" / "older.txt"
    empty = tree / "empty"
    write_file(newest, "new")
    write_file(older, "old")
    empty.mkdir()
    write_file(tree / "with-files" / ".dirdb", "cache")
    write_file(empty / ".dirdb", "cache")

    def set_date(path: Path, year: int):
        timestamp = datetime(year, 6, 15, 12).timestamp()
        os.utime(path, (timestamp, timestamp))

    set_date(newest, 2022)
    set_date(older, 2020)
    set_date(tree / "with-files" / ".dirdb", 2025)
    set_date(empty / ".dirdb", 2025)
    set_date(tree / "with-files" / "nested", 2024)
    set_date(tree / "with-files", 2024)
    set_date(empty, 2023)
    set_date(tree, 2024)

    out = run_treeop_pty(["-X", str(tree)], root, b"+q")
    plain = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", out)
    rows = plain.splitlines()
    for name in (str(tree), "with-files", "nested"):
        assert any(re.search(rf"{re.escape(name)}\s+\d+ bytes\s+2022-06-15 12:00$", row)
                   for row in rows)
    assert any(re.search(r"empty\s+\d+ bytes\s+2023-06-15 12:00$", row)
               for row in rows)


def test_explorer_statistics_human_sizes_and_grouped_counts(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    for index in range(1000):
        (tree / f"empty-{index}.dat").touch()
    with (tree / "large.dat").open("wb") as stream:
        stream.truncate(5_043_814)
    out = run_treeop_pty(["-X", str(tree)], root, b"iq")
    assert re.search(r"TOTAL\s+1_001 files\s+4\.81 MB", out)
    assert re.search(r"\.dat\s+1_001 files\s+4\.81 MB", out)
    assert "5043814 bytes" not in out


def test_explorer_statistics_groups_long_extensions(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / ("one." + "a" * 21), "x" * 20)
    write_file(tree / ("two." + "b" * 30), "x" * 30)
    write_file(tree / ("boundary." + "c" * 20), "x" * 10)
    out = run_treeop_pty(["-X", str(tree)], root, b"iq")
    stats = out.split("DIRECTORY STATISTICS", 1)[1]
    assert re.search(r"long extensions\s+2 files\s+50 bytes", stats)
    assert re.search(r"\." + "c" * 20 + r"\s+1 files\s+10 bytes", stats)
    assert "." + "a" * 21 not in stats
    assert "." + "b" * 30 not in stats


@pytest.mark.parametrize("keys", [b"\x03", b"/\x03", b"h\x03", b"i\x03"])
def test_explorer_ctrl_c_restores_terminal(tmp_path: Path, keys: bytes):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "file.txt", "hello")
    out = run_treeop_pty(["-X", str(tree)], root, keys)
    assert "\033[?1049l" in out
    assert "\033[?25h" in out
    assert (tree / "file.txt").exists()


def test_explorer_symlink_labels_and_trash(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "target.txt", "hello")
    (tree / "link").symlink_to("target.txt")
    (tree / "broken").symlink_to("missing\x1b(0")
    out = run_treeop_pty(["-X", str(tree)], root, b"\033[Bd23q")
    assert re.search(r"link -> target\.txt\s+symlink", out)
    assert "symlink (OK)" in out
    assert "symlink (broken)" in out
    assert re.search(r"broken -> missing\\x1b\(0\s+symlink", out)
    assert "\x1b(0" not in out
    assert "UNDO STACK" in out
    assert "TRASH EXPLORER" in out
    run_treeop_pty(["-X", str(tree)], root, b"2uq")
    assert (tree / "broken").is_symlink()
    assert os.readlink(tree / "broken") == "missing\x1b(0"


@pytest.mark.parametrize("columns", [60, 240])
def test_explorer_unicode_symlink_alignment(tmp_path: Path, columns: int):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    target = "äöüß_漢字_e\u0301.txt"
    write_file(tree / target, "hello")
    (tree / "link").symlink_to(target)
    (tree / "missing").symlink_to("ö" * 100 + ".txt")
    out = run_treeop_pty(["-X", str(tree)], root, b"q", columns=columns)
    plain = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", out)
    rows = [line for line in plain.splitlines() if "symlink (" in line]
    assert len(rows) == 2
    for line in rows:
        width = sum(0 if unicodedata.combining(c) else
                    2 if unicodedata.east_asian_width(c) in ("W", "F") else 1
                    for c in line)
        assert width == columns
        assert "\ufffd" not in line
        assert re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}$", line)
    if columns == 240:
        assert "link -> " + target in plain
    else:
        assert "..." in rows[1]


def test_explorer_sort_and_open(tmp_path: Path, monkeypatch):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    name = "document $(echo unsafe); file.txt"
    write_file(tree / name, "hello")
    mock_bin = tmp_path / "bin"
    log = tmp_path / "opened"
    for command in ("open", "xdg-open"):
        script = mock_bin / command
        write_file(script, '#!/bin/sh\nprintf "%s\\n" "$#" "$1" > "$TREEOP_OPEN_LOG"\n')
        script.chmod(0o755)
    monkeypatch.setenv("PATH", str(mock_bin) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("TREEOP_OPEN_LOG", str(log))
    out = run_treeop_pty(["-X", str(tree)], root, b"sso\033[Boq")
    assert "Sorted by size" in out
    assert "Sorted by date" in out
    assert "Select a regular file to open" in out
    assert "Opening " in out
    deadline = time.monotonic() + 2
    while not log.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert log.read_text().splitlines() == ["1", str(tree / name)]


def test_remove_interactive_safe_file_previews(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    (tree / "text.txt").write_bytes(b"hello\nterminal\x1b(0 safe\t\xc3\xa4\n")
    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"\033[Biq")
    assert "TEXT PREVIEW (SAFE ASCII)" in out
    assert "non-ASCII/control bytes never sent to terminal" not in out
    assert "terminal\\x1b(0 safe\\t\\xc3\\xa4" in out
    assert "\x1b(0" not in out
    (tree / "text.txt").write_bytes(b"\x00\x01ABC\xff\x1b")
    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"\033[Biq")
    assert "HEX PREVIEW" in out
    assert "00000000  00 01 41 42 43 ff 1b" in out
    assert "|..ABC..|" in out
    (tree / "text.txt").write_bytes(b"x" * 70000)
    out = run_treeop_pty(["--explore-interactive", str(tree)], root, b"\033[Biq")
    assert "Showing 70000 bytes" in out
    assert "truncated" not in out


def test_explorer_preview_cycles_hex_wide_hex_and_strings(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    (tree / "binary.dat").write_bytes(bytes(range(32)) + b"\0HELLO_WORLD\0abc\0")

    out = run_treeop_pty(["-X", str(tree)], root, b"\033[BiIIIq")
    assert out.count("HEX PREVIEW") >= 3
    assert "WIDE HEX PREVIEW" in out
    assert "STRINGS PREVIEW" in out
    strings_screen = out.split("STRINGS PREVIEW", 1)[1].split("HEX PREVIEW", 1)[0]
    strings_screen = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", strings_screen)
    assert re.search(r"(?m)^HELLO_WORLD\s*$", strings_screen)
    assert "00000021" not in strings_screen
    assert "abc" not in strings_screen


def test_explorer_strings_preview_scrolls_past_sparse_index(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    content = b"\0" + b"\0".join(f"word{index:04d}".encode() for index in range(1100))
    (tree / "many-strings.dat").write_bytes(content)

    out = run_treeop_pty(["-X", str(tree)], root, b"\033[BiII\033[Fq")
    assert "STRINGS PREVIEW" in out
    assert "word1099" in out


def test_explorer_preview_marks_256_mib_truncation(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    with (tree / "large.dat").open("wb") as stream:
        stream.truncate(256 * 1024 * 1024 + 1)

    out = run_treeop_pty(["-X", str(tree)], root, b"\033[Biq")
    assert "Showing 268435456 bytes (truncated at 256 MiB; file continues)" in out


def treedb_images(path: Path):
    raw = path.read_bytes()
    assert raw[:8] == b"TreeDB\0\0"
    assert struct.unpack_from("<Q", raw, 8)[0] == 1
    assert raw[16:24] == b"DIRS\0\0\0\0"
    count, stride = struct.unpack_from("<QQ", raw, 24)
    assert stride == 24
    entries = [struct.unpack_from("<QQQ", raw, 40 + i * stride) for i in range(count)]
    pos = 40 + count * stride
    assert raw[pos:pos + 8] == b"STRINGS\0"
    name_bytes = struct.unpack_from("<Q", raw, pos + 8)[0]
    names = raw[pos + 16:pos + 16 + name_bytes]
    pos += 16 + name_bytes
    assert raw[pos:pos + 8] == b"DIRDATA\0"
    image_bytes = struct.unpack_from("<Q", raw, pos + 8)[0]
    images = raw[pos + 16:]
    assert len(images) == image_bytes
    result = {}
    for index, offset, length in entries:
        prefix = names[index]
        if prefix <= 0xfc:
            name_length, start = prefix, index + 1
        else:
            width = {0xff: 2, 0xfe: 4, 0xfd: 8}[prefix]
            name_length = int.from_bytes(names[index + 1:index + 1 + width], "little")
            start = index + 1 + width
        name = names[start:start + name_length].decode("utf-8")
        result[name] = images[offset:offset + length]
    return result


@pytest.mark.parametrize("creation_mask, expected_mode", [(0o022, 0o644), (0o002, 0o664), (0o077, 0o600)])
def test_treedb_permissions_follow_umask_on_creation_and_regeneration(tmp_path: Path, creation_mask, expected_mode):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "file.txt", "safe")
    previous_mask = os.umask(creation_mask)
    try:
        run_treeop(["--generate-treedb", str(tree)], root)
        assert stat.S_IMODE((tree / ".treedb").stat().st_mode) == expected_mode
        assert stat.S_IMODE((tree / ".dirdb").stat().st_mode) == expected_mode
        (tree / ".treedb").chmod(0o600)
        run_treeop(["--generate-treedb", str(tree)], root)
        assert stat.S_IMODE((tree / ".treedb").stat().st_mode) == expected_mode
        assert treedb_images(tree / ".treedb")[""] == (tree / ".dirdb").read_bytes()
    finally:
        os.umask(previous_mask)


def test_generate_treedb_format_and_snapshot_loading(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "root.txt", "root data")
    write_file(tree / "nested" / "ümlaut.txt", "nested data")
    write_file(tree / ".hidden" / "secret.txt", "secret")
    (tree / "empty").mkdir()
    out = run_treeop(["--generate-treedb", str(tree)], root)
    assert f"Generated {tree / '.treedb'}" in out
    images = treedb_images(tree / ".treedb")
    assert set(images) == {"", "nested", ".hidden", "empty"}
    for relative, image in images.items():
        assert image == (tree / relative / ".dirdb").read_bytes()
    first = (tree / ".treedb").read_bytes()
    run_treeop(["--generate-treedb", str(tree)], root)
    assert (tree / ".treedb").read_bytes() == first
    assert not list(tree.glob(".treedb.tmp.*"))
    # Prove loading doesn't read dirdbs OR discover descendants on the drive.
    (tree / ".dirdb").write_bytes(b"not a database")
    shutil.rmtree(tree / "nested")
    out = run_treeop(["-v", "--list-files", str(tree)], root)
    assert "Loaded snapshot" in out
    assert "ümlaut.txt" in out
    assert "secret.txt" in out
    assert "root.txt" in out
    assert (tree / ".dirdb").read_bytes() == b"not a database"
    assert not (tree / "nested").exists()
    out = run_treeop(["--list-files", "--max-depth", "0", str(tree)], root)
    assert "root.txt" in out and "ümlaut.txt" not in out and "secret.txt" not in out


def test_treedb_loads_30_directories_without_tree_traversal(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    run_treeop(["--generate-treedb", str(tree)], root)
    image = treedb_images(tree / ".treedb")[""]
    directory_count = 30
    names, entries = bytearray(), bytearray()
    for index in range(directory_count):
        name = b"" if index == 0 else f"directory-{index:05}".encode()
        entries.extend(struct.pack("<QQQ", len(names), index * len(image), len(image)))
        names.extend(bytes([len(name)]) + name)
    raw = (b"TreeDB\0\0" + struct.pack("<Q", 1) + b"DIRS\0\0\0\0"
           + struct.pack("<QQ", directory_count, 24) + entries
           + b"STRINGS\0" + struct.pack("<Q", len(names)) + names
           + b"DIRDATA\0" + struct.pack("<Q", directory_count * len(image))
           + image * directory_count)
    (tree / ".treedb").write_bytes(raw)
    (tree / ".dirdb").write_bytes(b"must not be read")
    out = run_treeop(["--stats", str(tree)], root)
    assert re.search(r"dirs:\s+30\b", out)
    assert (tree / ".dirdb").read_bytes() == b"must not be read"
    assert len(list(tree.iterdir())) == 2  # No descendant directories were visited/created.


def test_treedb_intersection_and_safe_deletion_target(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    first, last = tmp_path / "first", tmp_path / "last"
    write_file(first / "nested" / "shared.txt", "shared")
    write_file(first / "only-first.txt", "only first")
    write_file(last / "shared.txt", "shared")
    write_file(last / "keep.txt", "unique last")
    baseline = run_treeop(["--intersect", str(first), str(last)], root)
    run_treeop(["--generate-treedb", str(first), str(last)], root)
    out = run_treeop(["--intersect", str(first), str(last)], root)
    # Intersection counts/sizes must match independently of elapsed-time output.
    fields = lambda text: re.findall(r"(?:unique-files|shared-files|total-files):[^\n]*", text)
    assert fields(out) == fields(baseline)
    shutil.rmtree(first / "nested")
    (first / ".dirdb").write_bytes(b"unreadable reference dirdb")
    write_file(last / "new-shared.txt", "shared")
    dry = run_treeop(["-v", "--intersect", "--remove-copies-from-last", "--dry-run", str(first), str(last)], root)
    assert f"Loaded snapshot {first / '.treedb'}" in dry
    assert f"Loaded snapshot {last / '.treedb'}" not in dry
    assert (last / ".treedb").exists()
    run_treeop(["--intersect", "--remove-copies-from-last", str(first), str(last)], root)
    assert not (last / "shared.txt").exists()
    assert not (last / "new-shared.txt").exists()
    assert (last / "keep.txt").exists()
    assert not (last / ".treedb").exists()
    assert (first / ".treedb").exists()
    assert (first / ".dirdb").read_bytes() == b"unreadable reference dirdb"


def test_treedb_relocation_and_explicit_regeneration(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "old.txt", "old")
    run_treeop(["--generate-treedb", str(tree)], root)
    relocated = tmp_path / "relocated"
    tree.rename(relocated)
    write_file(relocated / "new.txt", "new")
    out = run_treeop(["--list-files", str(relocated)], root)
    assert str(relocated) in out and "new.txt" not in out
    run_treeop(["--generate-treedb", str(relocated)], root)
    out = run_treeop(["--list-files", str(relocated)], root)
    assert "new.txt" in out
    assert re.search(r"files:\s+2", run_treeop(["--stats", str(relocated)], root))


@pytest.mark.parametrize("damage", ["tag", "version", "count", "stride", "offset", "truncated", "traversal"])
def test_treedb_rejects_corruption_without_remote_fallback(tmp_path: Path, damage: str):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "file.txt", "safe")
    run_treeop(["--generate-treedb", str(tree)], root)
    db = tree / ".treedb"
    raw = bytearray(db.read_bytes())
    if damage == "tag": raw[0] = ord("!")
    elif damage == "version": struct.pack_into("<Q", raw, 8, 999)
    elif damage == "count": struct.pack_into("<Q", raw, 24, 2**64 - 1)
    elif damage == "stride": struct.pack_into("<Q", raw, 32, 0)
    elif damage == "offset": struct.pack_into("<Q", raw, 48, 2**64 - 1)
    elif damage == "truncated": raw = raw[:-1]
    else:
        name_size = struct.unpack_from("<Q", raw, 72)[0]
        raw[80:81] = b"\x02.."
        struct.pack_into("<Q", raw, 72, name_size + 2)
    db.write_bytes(raw)
    dirdb = (tree / ".dirdb").read_bytes()
    result = run_treeop_result(["--list-files", str(tree)], root)
    assert result.returncode != 0
    assert ".treedb" in result.stderr + result.stdout
    assert db.read_bytes() == raw
    assert (tree / ".dirdb").read_bytes() == dirdb
    assert (tree / "file.txt").read_text() == "safe"
    run_treeop(["--generate-treedb", str(tree)], root)
    assert treedb_images(db)[""] == (tree / ".dirdb").read_bytes()


@pytest.mark.parametrize("extra", [["--max-depth", "0"], ["--intersect"], ["--dry-run"], ["--only", "*.txt"]])
def test_generate_treedb_rejects_partial_or_conflicting_operations(tmp_path: Path, extra):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "file.txt", "safe")
    result = run_treeop_result(["--generate-treedb", *extra, str(tree)], root)
    assert result.returncode != 0
    assert not (tree / ".treedb").exists()
    assert not (tree / ".dirdb").exists()


def test_generate_treedb_requires_directory_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    file = tmp_path / "file.txt"
    write_file(file, "safe")
    result = run_treeop_result(["--generate-treedb", str(file)], root)
    assert result.returncode != 0
    assert "requires directory arguments" in result.stdout + result.stderr
    assert not (tmp_path / ".treedb").exists()
    assert run_treeop_result(["--generate-treedb"], root).returncode != 0


@pytest.mark.parametrize("operation", ["--remove-files", "--remove-dirs"])
def test_filtered_remove_requires_an_effective_filter(tmp_path: Path, operation: str):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "keep.txt", "safe")
    argument_lists = [[operation, str(tree)], [operation, "--only", "", str(tree)]]
    if operation == "--remove-files":
        argument_lists += [[operation, "--min-size", "0", str(tree)],
                           [operation, "--max-size", "0", str(tree)]]
    for args in argument_lists:
        result = run_treeop_result(args, root)
        assert result.returncode != 0
        assert "require at least one non-empty filter" in result.stdout + result.stderr
    assert (tree / "keep.txt").read_text() == "safe"
    assert not (tree / ".dirdb").exists()


def test_help_documents_filter_precedence():
    root = Path(__file__).resolve().parents[1]
    result = run_treeop_result(["--help"], root)
    assert result.returncode == 0
    help_text = result.stdout + result.stderr
    assert "--only and --ionly form one inclusion set" in help_text
    assert "matching ANY exclusion pattern always excludes" in help_text
    assert "even if it also" in help_text
    assert "matches an inclusion pattern" in help_text
    assert "matching directory is pruned with its whole subtree" in help_text
    assert ".dirdb there is read or created" in help_text
    assert "Size filters are combined with the name match using AND" in help_text


@pytest.mark.parametrize("option,pattern", [("--exclude", "Lib*"), ("--iexclude", "library")])
def test_exclude_prunes_directory_before_dirdb_processing(tmp_path: Path, option: str, pattern: str):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "Library" / "top.txt", "excluded")
    write_file(tree / "Library" / "nested" / "deep.txt", "excluded")
    write_file(tree / "other" / "keep.txt", "included")
    out = run_treeop(["-p", option, pattern, str(tree)], root)
    assert (tree / ".dirdb").exists()
    assert (tree / "other" / ".dirdb").exists()
    assert not (tree / "Library" / ".dirdb").exists()
    assert not (tree / "Library" / "nested" / ".dirdb").exists()
    assert re.search(r"files:\s+1", out)


def test_only_does_not_prune_directories_but_exclude_does_for_treedb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "Library" / "inside.txt", "included by only")
    write_file(tree / "other" / "outside.txt", "outside")
    out = run_treeop(["--list-files", "--only", "*.txt", str(tree)], root)
    assert "inside.txt" in out
    assert (tree / "Library" / ".dirdb").exists()
    run_treeop(["--generate-treedb", str(tree)], root)
    (tree / "Library" / ".dirdb").write_bytes(b"must remain untouched")
    out = run_treeop(["--list-files", "--exclude", "Library", str(tree)], root)
    assert "inside.txt" not in out
    assert "outside.txt" in out
    assert (tree / "Library" / ".dirdb").read_bytes() == b"must remain untouched"


def test_exclusion_does_not_prune_explicit_root_itself(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "Library"
    write_file(tree / "file.txt", "explicit root")
    out = run_treeop(["--list-files", "--exclude", "Library", str(tree)], root)
    assert "file.txt" in out
    assert (tree / ".dirdb").exists()


@pytest.mark.parametrize("option", ["--min-size", "--max-size"])
def test_remove_dirs_rejects_size_filters(tmp_path: Path, option: str):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    file = tree / "delete-me" / "file.txt"
    write_file(file, "safe")
    result = run_treeop_result(["--remove-dirs", "--only", "delete*", option, "10", str(tree)], root)
    assert result.returncode != 0
    assert "does not support --min-size or --max-size" in result.stdout + result.stderr
    assert file.read_text() == "safe"
    assert not (tree / ".dirdb").exists()


def test_remove_files_filters_dry_run_and_updates_dirdbs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "small.tmp", "x" * 5)
    write_file(tree / "large.TMP", "x" * 20)
    write_file(tree / "keep.tmp", "x" * 30)
    write_file(tree / "nested" / "match.tmp", "x" * 15)
    write_file(tree / "nested" / "keep.txt", "x" * 15)
    dry = run_treeop(["--remove-files", "--ionly", "*.tmp", "--min-size", "10",
                      "--exclude", "keep.*", "--dry-run", str(tree)], root)
    assert "Would remove file" in dry
    assert re.search(r"removed-files:\s+2", dry)
    assert re.search(r"removed-dirs:\s+0", dry)
    assert all(path.exists() for path in [tree / "large.TMP", tree / "nested" / "match.tmp"])

    # Add this after the first database scan: removal must refresh and discover it.
    write_file(tree / "late.tmp", "x" * 25)
    run_treeop(["--generate-treedb", str(tree)], root)
    write_file(tree / "after-snapshot.tmp", "x" * 25)
    out = run_treeop(["--remove-files", "--ionly", "*.tmp", "--min-size", "10",
                      "--exclude", "keep.*", str(tree)], root)
    assert re.search(r"removed-files:\s+4", out)
    assert (tree / "small.tmp").exists()
    assert (tree / "keep.tmp").exists()
    assert (tree / "nested" / "keep.txt").exists()
    for name in ["large.TMP", "late.tmp", "after-snapshot.tmp"]:
        assert not (tree / name).exists()
    assert not (tree / "nested" / "match.tmp").exists()
    assert not (tree / ".treedb").exists()
    listed = run_treeop(["--list-files", str(tree)], root)
    assert "large.TMP" not in listed and "match.tmp" not in listed
    assert "small.tmp" in listed and "keep.tmp" in listed


def test_remove_files_supports_explicit_file_arguments_with_filter(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    selected = tree / "selected.log"
    other = tree / "other.log"
    write_file(selected, "selected")
    write_file(other, "other")
    run_treeop(["--remove-files", "--only", "*.log", str(selected)], root)
    assert not selected.exists()
    assert other.exists()


def test_remove_dirs_name_filters_and_suppresses_nested_matches(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "delete-parent" / "delete-child" / "large.bin", "x" * 30)
    write_file(tree / "skip-small" / "small.bin", "x" * 5)
    write_file(tree / "KEEP-UPPER" / "large.bin", "x" * 40)
    write_file(tree / "keep" / "large.bin", "x" * 40)
    dry = run_treeop(["--remove-dirs", "--ionly", "delete*",
                      "--dry-run", str(tree)], root)
    assert dry.count("Would remove directory recursively") == 1
    assert "delete-parent" in dry and "delete-child" not in dry.split("Would remove directory recursively", 1)[1]
    assert re.search(r"removed-dirs:\s+2", dry)
    assert re.search(r"removed-files:\s+1", dry)

    run_treeop(["--generate-treedb", str(tree)], root)
    out = run_treeop(["--remove-dirs", "--ionly", "delete*", str(tree)], root)
    assert re.search(r"removed-dirs:\s+2", out)
    assert not (tree / "delete-parent").exists()
    assert (tree / "skip-small").exists()
    assert (tree / "KEEP-UPPER").exists()
    assert (tree / "keep").exists()
    assert not (tree / ".treedb").exists()
    assert (tree / ".dirdb").exists()


def test_remove_dirs_protects_roots_and_rejects_file_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "delete-root"
    file = tree / "file.txt"
    write_file(file, "safe")
    out = run_treeop(["--remove-dirs", "--only", "delete*", str(tree)], root)
    assert re.search(r"removed-dirs:\s+0", out)
    assert file.exists()
    result = run_treeop_result(["--remove-dirs", "--only", "*.txt", str(file)], root)
    assert result.returncode != 0
    assert "requires directory arguments" in result.stdout + result.stderr
    assert file.exists()


def test_treedb_explorer_mutations_invalidate_snapshot(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "folder" / "file.txt", "safe")
    run_treeop(["--generate-treedb", str(tree)], root)
    run_treeop_pty(["-X", str(tree)], root, b"\033[Bdq")
    assert not (tree / ".treedb").exists()
    run_treeop(["--generate-treedb", str(tree)], root)
    run_treeop_pty(["-X", str(tree)], root, b"uq")
    assert not (tree / ".treedb").exists()
    assert (tree / "folder" / "file.txt").read_text() == "safe"


def test_intersect_stats_two_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same.txt", "hello")
    write_file(dir_a / "onlyA.txt", "only a")
    write_file(dir_b / "same.txt", "hello")
    write_file(dir_b / "onlyB.txt", "only b")

    out = run_treeop(["--intersect", str(dir_a), str(dir_b)], root)
    assert f"{dir_a}:" in out
    assert f"{dir_b}:" in out
    assert "unique-files:" in out
    assert "shared-files:" in out
    assert "total:" in out
    assert "total-files:" in out
    assert out.splitlines().count("----------------------------------------") == 2


def test_intersect_min_size_filters_file_sets(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "small-shared.txt", "xx")
    write_file(dir_b / "small-shared.txt", "xx")
    write_file(dir_a / "large-shared.txt", "large-data")
    write_file(dir_b / "large-shared.txt", "large-data")

    out = run_treeop(["--intersect", "--min-size", "5", str(dir_a), str(dir_b)], root)
    total_section = out.split("total:\n", 1)[1]

    assert re.search(r"total-files:\s+2", total_section)
    assert re.search(r"total-size:\s+20 bytes", total_section)
    assert re.search(r"shared-files:\s+2", total_section)
    assert "small-shared.txt" not in out


def test_intersect_file_arg_parent_does_not_include_child_dir_arg(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    parent = tmp_path / "parent"
    child = parent / "child"
    child.mkdir(parents=True)
    write_file(parent / "selected.txt", "parent-only")
    write_file(child / "child.txt", "child-only")

    out = run_treeop(["--intersect", str(parent / "selected.txt"), str(child)], root)
    parent_section = out.split(f"{parent}:\n", 1)[1].split("----------------------------------------", 1)[0]
    child_section = out.split(f"{child}:\n", 1)[1].split("----------------------------------------", 1)[0]
    total_section = out.split("total:\n", 1)[1]

    assert re.search(r"unique-files:\s+1", parent_section)
    assert re.search(r"shared-files:\s+0", parent_section)
    assert re.search(r"unique-files:\s+1", child_section)
    assert re.search(r"shared-files:\s+0", child_section)
    assert re.search(r"unique-files:\s+2", total_section)
    assert re.search(r"shared-files:\s+0", total_section)


@pytest.mark.parametrize("duplicate_root", [False, True])
def test_overlapping_roots_are_rejected(tmp_path: Path, duplicate_root: bool):
    root = Path(__file__).resolve().parents[1]
    parent = tmp_path / "parent"
    child = parent / "child"
    child.mkdir(parents=True)

    second_root = parent if duplicate_root else child
    result = run_treeop_result([str(parent), str(second_root)], root)

    assert result.returncode != 0
    assert "Error: Roots overlap:" in result.stdout
    assert str(parent) in result.stdout
    assert str(second_root) in result.stdout


def test_overlapping_roots_through_symlink_are_rejected(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    real_root = tmp_path / "real"
    real_root.mkdir()
    alias_root = tmp_path / "alias"
    alias_root.symlink_to(real_root, target_is_directory=True)

    result = run_treeop_result([str(real_root), str(alias_root)], root)

    assert result.returncode != 0
    assert "Error: Roots overlap:" in result.stdout
    assert str(real_root) in result.stdout
    assert str(alias_root) in result.stdout


def test_containment_reports_nested_complete_mostly_and_missing_dirs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "complete" / "nested" / "all.txt", "all")
    write_file(dir_b / "copies" / "all-copy.txt", "all")

    for i in range(10):
        write_file(dir_a / "mostly" / f"match-{i}.txt", f"match-{i}")
        write_file(dir_b / "elsewhere" / f"copy-{i}.txt", f"match-{i}")
    write_file(dir_a / "mostly" / "missing.txt", "missing")
    write_file(dir_a / "absent" / "only-a.txt", "only-a")
    write_file(dir_a / "absent" / "deep" / "nested.txt", "nested-only-a")
    write_file(dir_a / "mostly_not" / "match.txt", "mostly-not-match")
    write_file(dir_b / "mostly-not-copy.txt", "mostly-not-match")
    for i in range(10):
        write_file(dir_a / "mostly_not" / f"missing-{i}.txt", f"mostly-not-missing-{i}")
    write_file(dir_b / "extra" / "only-b.txt", "only-b")

    out = run_treeop(["--containment", str(dir_b), str(dir_a)], root)

    assert f"{dir_a} in previous roots ({dir_b}):" in out
    assert f"{dir_b} in previous roots" not in out
    assert "complete-dirs:" in out
    assert re.search(r"complete .*files=1 / 1 \(100.0%\)", out)
    assert "complete/nested" not in out
    assert "mostly-contained-dirs:" in out
    assert re.search(r"mostly .*files=10 / 11 \(90.9%\)", out)
    assert "mostly-not-contained-dirs:" not in out
    assert "not-contained-dirs:" not in out

    out = run_treeop(["--containment", "--show-not-contained", str(dir_b), str(dir_a)], root)

    assert "mostly-not-contained-dirs:" in out
    assert re.search(r"mostly_not .*files=1 / 11 \(9.1%\)", out)
    assert "not-contained-dirs:" in out
    assert re.search(r"absent .*files=0 / 2 \(0.0%\)", out)
    assert "absent/deep" not in out


def test_containment_combines_first_dirs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_c = tmp_path / "c"
    dir_a.mkdir()
    dir_b.mkdir()
    dir_c.mkdir()

    write_file(dir_a / "copy-one.txt", "one")
    write_file(dir_b / "copy-two.txt", "two")
    write_file(dir_c / "nested" / "one.txt", "one")
    write_file(dir_c / "nested" / "two.txt", "two")

    out = run_treeop(["-c", str(dir_a), str(dir_b), str(dir_c)], root)

    assert f"{dir_c} in previous roots ({dir_a}, {dir_b}):" in out
    assert re.search(r"files:\s+2 / 2 \(100.0%\)", out)
    assert re.search(r"\n  \. files=2 / 2 \(100.0%\)", out)
    assert "nested" not in out


def test_containment_suppresses_children_when_root_complete(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy.txt", "same")
    write_file(dir_b / "x" / "y" / "file.txt", "same")

    out = run_treeop(["--containment", str(dir_a), str(dir_b)], root)

    assert re.search(r"\n  \. files=1 / 1 \(100.0%\)", out)
    assert "x/y" not in out


def test_containment_suppresses_children_when_root_not_contained(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "different.txt", "different")
    write_file(dir_b / "x" / "y" / "file.txt", "missing")

    out = run_treeop(["--containment", "--show-not-contained", str(dir_a), str(dir_b)], root)

    assert re.search(r"\n  \. files=0 / 1 \(0.0%\)", out)
    assert "x/y" not in out


def test_containment_file_lists_honor_min_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy-contained.txt", "contained-large")
    write_file(dir_a / "copy-small.txt", "xx")
    write_file(dir_b / "contained.txt", "contained-large")
    write_file(dir_b / "missing.txt", "missing-large")
    write_file(dir_b / "small-contained.txt", "xx")
    write_file(dir_b / "small-missing.txt", "yy")

    out = run_treeop([
        "--containment",
        "--show-contained-files",
        "--show-not-contained-files",
        "--min-size",
        "5",
        str(dir_a),
        str(dir_b),
    ], root)

    contained = out.split("contained-files:\n", 1)[1].split("not-contained-files:\n", 1)[0]
    not_contained = out.split("not-contained-files:\n", 1)[1]

    assert "contained.txt" in contained
    assert "missing.txt" not in contained
    assert "small-contained.txt" not in contained
    assert "missing.txt" in not_contained
    assert "contained.txt" not in not_contained
    assert "small-missing.txt" not in not_contained


def test_show_contained_files_lists_contained_files(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy.txt", "contained")
    write_file(dir_b / "contained.txt", "contained")
    write_file(dir_b / "missing.txt", "missing")

    out = run_treeop(["--containment", "--show-contained-files", str(dir_a), str(dir_b)], root)

    contained = out.split("contained-files:\n", 1)[1]
    assert "contained.txt" in contained
    assert "missing.txt" not in contained


def test_containment_file_lists_require_containment(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    result = run_treeop_result(["--show-contained-files", str(dir_a), str(dir_b)], root)
    assert result.returncode != 0
    assert "--show-contained-files/--show-not-contained-files require --containment." in result.stdout
    assert not (dir_a / ".dirdb").exists()
    assert not (dir_b / ".dirdb").exists()


def test_show_not_contained_requires_containment(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    result = run_treeop_result(["--show-not-contained", str(dir_a), str(dir_b)], root)
    assert result.returncode != 0
    assert "--show-not-contained requires --containment." in result.stdout
    assert not (dir_a / ".dirdb").exists()
    assert not (dir_b / ".dirdb").exists()


def test_containment_requires_at_least_two_dirs_before_processing(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    result = run_treeop_result(["--containment", str(dir_a)], root)
    assert result.returncode != 0
    assert "--containment requires at least two paths." in result.stdout
    assert not (dir_a / ".dirdb").exists()


def test_remove_contained_dirs_dry_run(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy-one.txt", "one")
    write_file(dir_a / "copy-two.txt", "two")
    write_file(dir_b / "complete" / "nested" / "one.txt", "one")
    write_file(dir_b / "complete" / "two.txt", "two")
    write_file(dir_b / "partial" / "one.txt", "one")
    write_file(dir_b / "partial" / "unique.txt", "unique")

    out = run_treeop(["--containment", "--remove-contained-dirs", "--dry-run", str(dir_a), str(dir_b)], root)

    assert "remove-contained-dirs:" in out
    assert f"Would remove dir {dir_b / 'complete'}" in out
    assert re.search(r"removed-dirs:\s+2", out)
    assert re.search(r"removed-files:\s+2", out)
    assert (dir_b / "complete" / "nested" / "one.txt").exists()
    assert (dir_b / "partial" / "unique.txt").exists()


def test_remove_contained_dirs_actual(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy-one.txt", "one")
    write_file(dir_a / "copy-two.txt", "two")
    write_file(dir_b / "complete" / "nested" / "one.txt", "one")
    write_file(dir_b / "complete" / "two.txt", "two")
    write_file(dir_b / "partial" / "one.txt", "one")
    write_file(dir_b / "partial" / "unique.txt", "unique")

    out = run_treeop(["--containment", "--remove-contained-dirs", str(dir_a), str(dir_b)], root)

    assert "remove-contained-dirs:" in out
    assert re.search(r"removed-dirs:\s+2", out)
    assert re.search(r"removed-files:\s+2", out)
    assert not (dir_b / "complete").exists()
    assert (dir_b / "partial" / "one.txt").exists()
    assert (dir_b / "partial" / "unique.txt").exists()


def test_remove_contained_requires_containment(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    result = run_treeop_result(["--remove-contained-dirs", str(dir_a), str(dir_b)], root)

    assert result.returncode != 0
    assert "--remove-contained-dirs/--remove-contained-files require --containment." in result.stdout
    assert not (dir_a / ".dirdb").exists()
    assert not (dir_b / ".dirdb").exists()


def test_remove_contained_files_dry_run(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy.txt", "contained")
    write_file(dir_b / "contained.txt", "contained")
    write_file(dir_b / "missing.txt", "missing")

    out = run_treeop(["--containment", "--remove-contained-files", "--dry-run", str(dir_a), str(dir_b)], root)

    assert "remove-contained-files:" in out
    assert f"Would remove {dir_b / 'contained.txt'}" in out
    assert re.search(r"removed-files:\s+1", out)
    assert (dir_b / "contained.txt").exists()
    assert (dir_b / "missing.txt").exists()


def test_remove_contained_files_actual(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "copy.txt", "contained")
    write_file(dir_a / "small-copy.txt", "xx")
    write_file(dir_b / "contained.txt", "contained")
    write_file(dir_b / "small-contained.txt", "xx")
    write_file(dir_b / "missing.txt", "missing")

    out = run_treeop(["--containment", "--remove-contained-files", "--min-size", "5", str(dir_a), str(dir_b)], root)

    assert "remove-contained-files:" in out
    assert re.search(r"removed-files:\s+1", out)
    assert not (dir_b / "contained.txt").exists()
    assert (dir_b / "small-contained.txt").exists()
    assert (dir_b / "missing.txt").exists()


def test_remove_contained_dirs_and_files_conflict(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    result = run_treeop_result(["--containment", "--remove-contained-dirs", "--remove-contained-files", str(dir_a), str(dir_b)], root)

    assert result.returncode != 0
    assert "Cannot combine --remove-contained-dirs with --remove-contained-files." in result.stdout
    assert not (dir_a / ".dirdb").exists()
    assert not (dir_b / ".dirdb").exists()


def test_find_overlapping_dirs_top_lists_best_pair(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "source" / "shared-one.txt", "shared-one")
    write_file(dir_a / "source" / "shared-two.txt", "shared-two")
    write_file(dir_a / "source" / "only-a.txt", "only-a")
    write_file(dir_b / "copy" / "copy-one.txt", "shared-one")
    write_file(dir_b / "copy" / "copy-two.txt", "shared-two")
    write_file(dir_b / "copy" / "only-b.txt", "only-b")
    write_file(dir_b / "partial" / "copy-one.txt", "shared-one")
    write_file(dir_b / "partial" / "different.txt", "different")

    out = run_treeop(["--find-overlapping-dirs", "--top", "1", str(dir_a), str(dir_b)], root)

    assert "overlapping-dirs:" in out
    assert f"A: {dir_a / 'source'}" in out or f"A: {dir_b / 'copy'}" in out
    assert f"B: {dir_b / 'copy'}" in out or f"B: {dir_a / 'source'}" in out
    assert "partial" not in out
    assert "shared in files:" not in out
    assert "shared in bytes:" not in out
    assert re.search(r"shared:\s+\d+\.?\d*%/\s*\d+\.?\d* bytes,\s+66\.7%/\s*2 files", out)
    assert re.search(r"only in A:\s+\d+\.?\d*%/\s*\d+\.?\d* bytes,\s+33\.3%/\s*1 files\s+\(\d+\.?\d* bytes/3 files total in A\)", out)
    assert re.search(r"only in B:\s+\d+\.?\d*%/\s*\d+\.?\d* bytes,\s+33\.3%/\s*1 files\s+\(\d+\.?\d* bytes/3 files total in B\)", out)
    assert out.index("shared:") < out.index("only in A:")


def test_find_overlapping_dirs_honors_min_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "x" / "small.txt", "hi")
    write_file(dir_b / "y" / "small-copy.txt", "hi")
    write_file(dir_a / "x" / "large.txt", "large-shared")
    write_file(dir_b / "y" / "large-copy.txt", "large-shared")

    out = run_treeop(["--find-overlapping-dirs", "--top", "1", "--min-size", "5", str(dir_a), str(dir_b)], root)

    assert re.search(r"shared:\s+100\.0%/\s*\d+\.?\d* bytes,\s+100\.0%/\s*1 files", out)


def test_find_overlapping_dirs_sorts_by_shared_bytes_percent(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "mostly_bytes" / "big.txt", "x" * 100)
    write_file(dir_a / "mostly_bytes" / "small-unique.txt", "u")
    write_file(dir_b / "big_copy" / "big-copy.txt", "x" * 100)

    write_file(dir_a / "mostly_files" / "one.txt", "one")
    write_file(dir_a / "mostly_files" / "two.txt", "two")
    write_file(dir_a / "mostly_files" / "large-unique.txt", "y" * 100)
    write_file(dir_b / "small_copies" / "one-copy.txt", "one")
    write_file(dir_b / "small_copies" / "two-copy.txt", "two")

    out = run_treeop(["--find-overlapping-dirs", "--top", "1", str(dir_a), str(dir_b)], root)

    assert f"A: {dir_b / 'big_copy'}" in out
    assert f"B: {dir_a / 'mostly_bytes'}" in out
    assert "mostly_files" not in out


def test_find_overlapping_dirs_omits_zero_shared_bytes(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "x" / "one.txt", "one")
    write_file(dir_b / "y" / "two.txt", "two")

    out = run_treeop(["--find-overlapping-dirs", str(dir_a), str(dir_b)], root)

    assert "overlapping-dirs:" in out
    assert "  (none)" in out
    assert "A:" not in out
    assert "shared:" not in out


def test_find_overlapping_abbreviated_option(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "x" / "one.txt", "one")
    write_file(dir_b / "y" / "copy.txt", "one")

    out = run_treeop(["--find-overlapping", "--top", "1", str(dir_a), str(dir_b)], root)

    assert "overlapping-dirs:" in out
    assert f"A: {dir_a / 'x'}" in out or f"A: {dir_b / 'y'}" in out


def test_find_overlapping_dirs_prints_only_best_direction_per_pair(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "large" / "shared.txt", "shared")
    write_file(dir_a / "large" / "unique.txt", "unique")
    write_file(dir_b / "small" / "copy.txt", "shared")

    out = run_treeop(["--find-overlapping-dirs", str(dir_a), str(dir_b)], root)

    assert out.count("\nA: ") == 1
    assert f"A: {dir_b / 'small'}" in out
    assert f"B: {dir_a / 'large'}" in out


def test_find_overlapping_dirs_warns_and_skips_remove_when_internal_duplicates(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "dupdir" / "one.txt", "same")
    write_file(dir_a / "dupdir" / "two.txt", "same")
    write_file(dir_b / "copydir" / "copy.txt", "same")

    out = run_treeop(["--find-overlapping-dirs", "--remove-copies", "--dry-run", "--top", "1", str(dir_a), str(dir_b)], root)

    assert "warning: B contains internal duplicates:" in out or "warning: A contains internal duplicates:" in out
    assert re.search(r"remove from A:\s+0 bytes,\s+0 files", out)
    assert re.search(r"remove from B:\s+0 bytes,\s+0 files", out)
    assert (dir_a / "dupdir" / "one.txt").exists()
    assert (dir_a / "dupdir" / "two.txt").exists()
    assert (dir_b / "copydir" / "copy.txt").exists()


def test_find_redundant_dirs_top_sorts_by_redundant_bytes(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_c = tmp_path / "c"
    dir_d = tmp_path / "d"
    dir_a.mkdir()
    dir_b.mkdir()
    dir_c.mkdir()
    dir_d.mkdir()

    write_file(dir_a / "many" / "large.txt", "abcde")
    write_file(dir_a / "many" / "small.txt", "xy")
    write_file(dir_b / "large_copy" / "large.txt", "abcde")
    write_file(dir_c / "small_copy" / "small.txt", "xy")
    write_file(dir_d / "unique" / "unique.txt", "unique")

    out = run_treeop(["--find-redundant-dirs", "--top", "2", str(dir_a), str(dir_b), str(dir_c), str(dir_d)], root)

    assert "redundant-dirs:" in out
    assert f"7 bytes / 2 files redundant" in out
    assert f"5 bytes / 1 files redundant" in out
    assert f"{dir_a / 'many'}" in out
    assert f"{dir_b / 'large_copy'}" in out
    assert f"{dir_c / 'small_copy'}" not in out
    assert f"{dir_d / 'unique'}" not in out
    assert out.index(str(dir_a / "many")) < out.index(str(dir_b / "large_copy"))


def test_find_redundant_dirs_honors_min_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "mixed" / "large.txt", "abcde")
    write_file(dir_a / "mixed" / "small.txt", "xy")
    write_file(dir_b / "copies" / "large.txt", "abcde")
    write_file(dir_b / "copies" / "small.txt", "xy")

    out = run_treeop(["--find-redundant-dirs", "--min-size", "5", str(dir_a), str(dir_b)], root)

    assert f"5 bytes / 1 files redundant" in out
    assert f"7 bytes / 2 files redundant" not in out


def test_remove_dir_internal_copies_dry_run_verbose(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    old = dir_a / "dupdir" / "old.txt"
    new = dir_a / "dupdir" / "new.txt"
    write_file(old, "same")
    write_file(new, "same")
    os.utime(old, (1000, 1000))
    os.utime(new, (2000, 2000))

    out = run_treeop(["--remove-dir-internal-copies", "--dry-run", "-vvv", str(dir_a)], root)

    assert "remove-dir-internal-copies:" in out
    assert re.search(r"removed-files:\s+1", out)
    assert re.search(r"^[0-9a-f]+: Would remove ", out, re.MULTILINE)
    assert f"Would remove {new}" in out
    assert "kept old.txt" in out
    assert f"kept {old}" not in out
    assert "removed-date=" in out
    assert "kept-date=" in out
    assert "size=4 bytes" in out
    assert "hash=" not in out
    assert old.exists()
    assert new.exists()


def test_remove_dir_internal_copies_verbose_prints_kept_file(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    old = dir_a / "dupdir" / "old.txt"
    new = dir_a / "dupdir" / "new.txt"
    write_file(old, "same")
    write_file(new, "same")
    os.utime(old, (1000, 1000))
    os.utime(new, (2000, 2000))

    out = run_treeop(["--remove-dir-internal-copies", "--dry-run", "-v", str(dir_a)], root)

    assert re.search(r"^[0-9a-f]+: Would remove ", out, re.MULTILINE)
    assert f"Would remove {new}" in out
    assert "kept old.txt" in out
    assert "removed-date=" not in out
    assert "size=4 bytes" not in out


def test_remove_dir_internal_copies_actual(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    old = dir_a / "dupdir" / "old.txt"
    new = dir_a / "dupdir" / "new.txt"
    write_file(old, "same")
    write_file(new, "same")
    os.utime(old, (1000, 1000))
    os.utime(new, (2000, 2000))

    out = run_treeop(["--remove-dir-internal-copies", str(dir_a)], root)

    assert "remove-dir-internal-copies:" in out
    assert re.search(r"removed-files:\s+1", out)
    assert old.exists()
    assert not new.exists()


def test_remove_dir_internal_copies_interactive_dry_run(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    old = dir_a / "dupdir" / "old.txt"
    new = dir_a / "dupdir" / "new.txt"
    write_file(old, "x" * 1234)
    write_file(new, "x" * 1234)
    os.utime(old, (1000, 1000))
    os.utime(new, (2000, 2000))

    out = run_treeop_pty(
        ["--remove-dir-internal-copies", "--interactive", "--dry-run", str(dir_a)],
        root,
        b"tt\033[Brq",
    )

    assert "treeop interactive remove-dir-internal-copies (dry-run)" in out
    assert "  Group  Hash      Size            Date                 File" in out
    assert "1_234" in out
    assert "\x1b[37m  Group" in out
    assert "\x1b[32m" in out
    assert "\x1b[44;37m" in out
    assert "\x1b[41;37m" in out
    assert "\x1b[46;30m" in out
    assert "1970-01-01 00:33:20" in out
    assert "redundant-files: 1  redundant-bytes: 1_234" in out
    assert "redundant-files: 0  redundant-bytes: 0" in out
    assert "40;30" in out
    assert "107;97" in out
    assert "color matrix: t returns to file list, q quits" in out
    assert f"Would remove {new}" in out
    assert "No redundant files remain." in out
    assert "remove-dir-internal-copies:" in out
    assert re.search(r"removed-files:\s+1", out)
    assert old.exists()
    assert new.exists()


def test_remove_dir_internal_copies_interactive_page_down(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    for i in range(12):
        old = dir_a / "dupdir" / f"{i:02d}-old.txt"
        new = dir_a / "dupdir" / f"{i:02d}-new.txt"
        write_file(old, f"same-{i}")
        write_file(new, f"same-{i}")
        os.utime(old, (1000 + i, 1000 + i))
        os.utime(new, (2000 + i, 2000 + i))

    out = run_treeop_pty(
        ["--remove-dir-internal-copies", "--interactive", "--dry-run", str(dir_a)],
        root,
        b"\033[6~rq",
    )

    assert "PgUp/PgDn: page" in out
    assert f"Would remove {dir_a / 'dupdir' / '04-new.txt'}" in out
    assert re.search(r"removed-files:\s+1", out)
    assert (dir_a / "dupdir" / "04-new.txt").exists()


def test_remove_dir_internal_copies_runs_before_overlap_remove_copies(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    a_old = dir_a / "dupdir" / "old.txt"
    a_new = dir_a / "dupdir" / "new.txt"
    b_copy = dir_b / "copydir" / "copy.txt"
    write_file(a_old, "same")
    write_file(a_new, "same")
    write_file(b_copy, "same")
    os.utime(a_old, (1000, 1000))
    os.utime(a_new, (2000, 2000))
    os.utime(b_copy, (3000, 3000))

    out = run_treeop([
        "--remove-dir-internal-copies",
        "--find-overlapping-dirs",
        "--remove-copies",
        "--top",
        "1",
        str(dir_a),
        str(dir_b),
    ], root)

    assert "warning:" not in out
    assert re.search(r"remove from B:\s+\d+ bytes,\s+1 files", out)
    assert a_old.exists()
    assert not a_new.exists()
    assert not b_copy.exists()


def test_find_overlapping_dirs_remove_copies_dry_run_and_verbose(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    a_old = dir_a / "pair" / "a-old.txt"
    a_new = dir_a / "pair" / "a-new.txt"
    b_old = dir_b / "pair" / "b-old.txt"
    b_new = dir_b / "pair" / "b-new.txt"
    write_file(a_old, "keep-a")
    write_file(b_new, "keep-a")
    write_file(b_old, "keep-b")
    write_file(a_new, "keep-b")
    os.utime(a_old, (1000, 1000))
    os.utime(b_new, (2000, 2000))
    os.utime(b_old, (1000, 1000))
    os.utime(a_new, (2000, 2000))

    out = run_treeop([
        "--find-overlapping-dirs",
        "--remove-copies",
        "--dry-run",
        "-vv",
        "--top",
        "1",
        str(dir_a),
        str(dir_b),
    ], root)

    assert re.search(r"remove from A:\s+\d+\.?\d* bytes,\s+1 files", out)
    assert re.search(r"remove from B:\s+\d+\.?\d* bytes,\s+1 files", out)
    assert f"Would remove A {a_new}" in out
    assert f"Would remove B {b_new}" in out
    assert f"kept {b_old}" in out
    assert f"kept {a_old}" in out
    assert "removed-date=" in out
    assert "kept-date=" in out
    assert a_old.exists()
    assert a_new.exists()
    assert b_old.exists()
    assert b_new.exists()


def test_find_overlapping_dirs_remove_copies_actual_preserves_oldest(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    a_old = dir_a / "pair" / "a-old.txt"
    a_new = dir_a / "pair" / "a-new.txt"
    b_old = dir_b / "pair" / "b-old.txt"
    b_new = dir_b / "pair" / "b-new.txt"
    write_file(a_old, "keep-a")
    write_file(b_new, "keep-a")
    write_file(b_old, "keep-b")
    write_file(a_new, "keep-b")
    os.utime(a_old, (1000, 1000))
    os.utime(b_new, (2000, 2000))
    os.utime(b_old, (1000, 1000))
    os.utime(a_new, (2000, 2000))

    out = run_treeop(["--find-overlapping-dirs", "--remove-copies", "--top", "1", str(dir_a), str(dir_b)], root)

    assert re.search(r"remove from A:\s+\d+\.?\d* bytes,\s+1 files", out)
    assert re.search(r"remove from B:\s+\d+\.?\d* bytes,\s+1 files", out)
    assert a_old.exists()
    assert not a_new.exists()
    assert b_old.exists()
    assert not b_new.exists()


def test_top_requires_find_operation(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()

    result = run_treeop_result(["--top", "1", str(dir_a)], root)

    assert result.returncode != 0
    assert "--top requires --find-overlapping-dirs or --find-redundant-dirs." in result.stdout
    assert not (dir_a / ".dirdb").exists()


def test_remove_copies_dry_run(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same.txt", "hello")
    write_file(dir_b / "same.txt", "hello")

    out = run_treeop(["--intersect", "--remove-copies", "--dry-run", str(dir_a), str(dir_b)], root)
    assert (dir_a / "same.txt").exists()
    assert (dir_b / "same.txt").exists()
    assert "Would remove" in out
    assert re.search(r"removed-files:\s+1", out)


def test_remove_copies_verbose_prints_extension_stats(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same.txt", "hello")
    write_file(dir_b / "same.txt", "hello")
    write_file(dir_a / "same.jpg", "image")
    write_file(dir_b / "same.jpg", "image")

    out = run_treeop(["--intersect", "--remove-copies", "--dry-run", "-v", str(dir_a), str(dir_b)], root)

    assert "extension-stats:" in out
    assert re.search(r"\.txt\s*:\s*1 files,\s*5 bytes", out)
    assert re.search(r"\.jpg\s*:\s*1 files,\s*5 bytes", out)


def test_remove_copies_actual(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same.txt", "hello")
    write_file(dir_b / "same.txt", "hello")

    out = run_treeop(["--intersect", "--remove-copies", str(dir_a), str(dir_b)], root)
    assert (dir_a / "same.txt").exists()
    assert not (dir_b / "same.txt").exists()
    assert re.search(r"removed-files:\s+1", out)


def test_remove_copies_from_last(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_c = tmp_path / "c"
    dir_a.mkdir()
    dir_b.mkdir()
    dir_c.mkdir()

    write_file(dir_a / "same.txt", "hello")
    write_file(dir_b / "same.txt", "hello")
    write_file(dir_c / "same.txt", "hello")

    out = run_treeop(["--intersect", "--remove-copies-from-last", str(dir_a), str(dir_b), str(dir_c)], root)
    assert (dir_a / "same.txt").exists()
    assert (dir_b / "same.txt").exists()
    assert not (dir_c / "same.txt").exists()
    assert re.search(r"removed-files:\s+1", out)


def test_remove_copies_without_intersect(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same.txt", "hello")
    time.sleep(1.1)
    write_file(dir_b / "same.txt", "hello")

    out = run_treeop(["--remove-copies", str(dir_a), str(dir_b)], root)
    assert (dir_a / "same.txt").exists()
    assert not (dir_b / "same.txt").exists()
    assert re.search(r"removed-files:\s+1", out)


def test_remove_copies_interactive_dry_run(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    old = dir_a / "same.txt"
    new = dir_b / "same.txt"
    write_file(old, "hello")
    write_file(new, "hello")
    os.utime(old, (1000, 1000))
    os.utime(new, (2000, 2000))

    out = run_treeop_pty(
        ["--remove-copies", "--interactive", "--dry-run", str(dir_a), str(dir_b)],
        root,
        b"\033[Brq",
    )

    assert "treeop interactive remove-copies (dry-run)" in out
    assert "redundant-files: 1  redundant-bytes: 5" in out
    assert f"Would remove {new}" in out
    assert "No redundant files remain." in out
    assert "remove-copies:" in out
    assert re.search(r"removed-files:\s+1", out)
    assert old.exists()
    assert new.exists()


def test_remove_copies_interactive_adjusts_min_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "small.txt", "x")
    write_file(dir_b / "small.txt", "x")
    write_file(dir_a / "large.txt", "yy")
    write_file(dir_b / "large.txt", "yy")

    out = run_treeop_pty(
        ["--remove-copies", "--interactive", "--dry-run", str(dir_a), str(dir_b)],
        root,
        b"mmq",
    )

    assert "m/M: min-size" in out
    assert "redundant-files: 2  redundant-bytes: 3  min-size: 0" in out
    assert "min-size increased to 1" in out
    assert "min-size increased to 2" in out
    assert "redundant-files: 1  redundant-bytes: 2  min-size: 2" in out
    assert (dir_a / "small.txt").exists()
    assert (dir_b / "small.txt").exists()
    assert (dir_a / "large.txt").exists()
    assert (dir_b / "large.txt").exists()


def test_stats_hardlinked_and_redundant(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    root_dir = tmp_path / "root"
    sub_dir = root_dir / "sub"
    root_dir.mkdir()
    sub_dir.mkdir()

    write_file(root_dir / "unique.txt", "abc")
    write_file(root_dir / "dup.txt", "dupe")
    write_file(sub_dir / "dup_copy.txt", "dupe")
    write_file(root_dir / "hl.txt", "hlink!")
    os.link(root_dir / "hl.txt", sub_dir / "hl_link.txt")

    out = run_treeop(["--stats", str(root_dir)], root)

    def stat_value(label: str) -> int:
        match = re.search(rf"{label}\s+([0-9]+)", out, re.MULTILINE)
        assert match, f"Missing {label} in output: {out}"
        return int(match.group(1))

    assert stat_value("files:") == 5
    assert stat_value("dirs:") == 2
    assert stat_value("total-size:") == 23
    assert stat_value("redundant-files:") == 1
    assert stat_value("redundant-size:") == 4
    assert stat_value("hardlinked-files:") == 1
    assert stat_value("hardlinked-size:") == 6


def test_scan_hashes_cross_root_hardlinks_once(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    file_a = dir_a / "shared.bin"
    file_a.write_bytes(b"x" * (1024 * 1024))
    os.link(file_a, dir_b / "shared.bin")

    out = run_treeop(["--stats", str(dir_a), str(dir_b)], root)

    # One per-root line plus the aggregate total; hashing both roots would produce three.
    assert out.count("hash-size:") == 2
    assert "hash-size:              1.000 MB" in out


def test_scan_seeds_inode_hash_cache_from_dirdb(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    file_a = dir_a / "shared.bin"
    file_a.write_bytes(b"x" * (1024 * 1024))

    # The database records one link; a later incremental backup makes that stale.
    run_treeop([str(dir_a)], root)
    os.link(file_a, dir_b / "shared.bin")
    out = run_treeop(["--stats", str(dir_a), str(dir_b)], root)

    assert "hash-size:" not in out
    assert (dir_b / ".dirdb").exists()


def test_copied_stale_dirdb_is_updated_with_its_subtree(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    source = tmp_path / "source"
    source_sub = source / "sub"
    source_sub.mkdir(parents=True)
    write_file(source / "root.txt", "root-content")
    write_file(source_sub / "child.txt", "child-content")
    run_treeop([str(source)], root)

    copied = tmp_path / "copied"
    shutil.copytree(source, copied)

    # Make the copied subdirectory database fresh first. The stale root database
    # must nevertheless force it to be updated again without probing its first file.
    run_treeop([str(copied / "sub")], root)
    out = run_treeop(["--list-files", str(copied)], root)

    assert f"Updating stale {copied / '.dirdb'}" in out
    assert f"Updating stale {copied / 'sub' / '.dirdb'}" in out
    assert "root.txt" in out
    assert "child.txt" in out

    fresh_out = run_treeop(["--list-files", str(copied)], root)
    assert "Updating stale" not in fresh_out


@pytest.mark.parametrize("changed_field", ["size", "time"])
def test_stale_dirdb_first_file_metadata_is_updated(tmp_path: Path, changed_field: str):
    root = Path(__file__).resolve().parents[1]
    root_dir = tmp_path / "root"
    root_dir.mkdir()
    first_file = root_dir / "first.txt"
    write_file(first_file, "old")
    original_stat = first_file.stat()
    run_treeop([str(root_dir)], root)

    if changed_field == "size":
        write_file(first_file, "new-size")
        os.utime(first_file, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
    else:
        os.utime(first_file, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns + 1_000_000_000))

    out = run_treeop(["--list-files", str(root_dir)], root)

    assert f"Updating stale {root_dir / '.dirdb'}" in out
    fresh_out = run_treeop(["--list-files", str(root_dir)], root)
    assert "Updating stale" not in fresh_out


def test_stats_total_for_multiple_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same-a.txt", "dupe")
    write_file(dir_a / "only-a.txt", "aaa")
    write_file(dir_b / "same-b.txt", "dupe")
    write_file(dir_b / "only-b.txt", "bbbbb")

    out = run_treeop([str(dir_a), str(dir_b)], root)
    assert f"{dir_a}\n" in out
    assert f"{dir_b}\n" in out
    assert "total:\n" in out
    assert out.splitlines().count("----------------------------------------") == 2

    total_section = out.split("total:\n", 1)[1]

    def total_stat_value(label: str) -> int:
        match = re.search(rf"{label}\s+([0-9]+)", total_section, re.MULTILINE)
        assert match, f"Missing {label} in total section: {out}"
        return int(match.group(1))

    assert total_stat_value("files:") == 4
    assert total_stat_value("dirs:") == 2
    assert total_stat_value("total-size:") == 16
    assert total_stat_value("redundant-files:") == 1
    assert total_stat_value("redundant-size:") == 4


def test_stats_group_plain_counts_with_underscores_and_keep_alignment(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    root_dir = tmp_path / "root"
    root_dir.mkdir()
    for i in range(1000):
        (root_dir / f"file-{i:04d}").touch()

    out = run_treeop(["--stats", str(root_dir)], root)
    files_line = next(line for line in out.splitlines() if line.startswith("files:"))
    dirs_line = next(line for line in out.splitlines() if line.startswith("dirs:"))

    assert files_line.split() == ["files:", "1_000"]
    assert dirs_line.split() == ["dirs:", "1"]
    assert files_line.index("1_000") + len("1_000") == dirs_line.index("1") + len("1")
    assert re.search(r"total-size:\s+0 bytes", out)


def test_stats_min_size_filters_stats_not_dirdb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "small.txt", "xx")
    write_file(dir_a / "large.txt", "large-data")

    out = run_treeop(["--stats", "--min-size", "5", str(dir_a)], root)
    assert re.search(r"files:\s+1", out)
    assert re.search(r"total-size:\s+10 bytes", out)
    assert (dir_a / ".dirdb").exists()

    file_list = run_treeop(["--list-files", "--min-size", "5", str(dir_a)], root)
    assert "small.txt" not in file_list
    assert "large.txt" in file_list


def test_stats_max_size_filter(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "small.txt", "xx")
    write_file(dir_a / "large.txt", "large-data")

    out = run_treeop(["--stats", "--max-size", "5", str(dir_a)], root)
    assert re.search(r"files:\s+1", out)
    assert re.search(r"total-size:\s+2 bytes", out)


def test_list_files_groups_size_digits_with_underscores(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    file = tree / "large.bin"
    with file.open("wb") as stream:
        stream.truncate(1_234_567)
    out = run_treeop(["--list-files", str(tree)], root)
    row = next(line for line in out.splitlines() if line.endswith("large.bin"))
    assert row.split()[0] == "1_234_567"


def test_list_files_only_and_exclude_filters_filename(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    (dir_a / "sub").mkdir(parents=True)
    write_file(dir_a / "photo.jpg", "jpg")
    write_file(dir_a / "sub" / "nested.png", "png")
    write_file(dir_a / "note.txt", "txt")
    write_file(dir_a / "photo.jpg~", "backup")

    out = run_treeop(["--list-files", "--only", "*.jpg,*.png", "--exclude", "*~", str(dir_a)], root)
    assert "photo.jpg" in out
    assert "nested.png" in out
    assert "note.txt" not in out
    assert "photo.jpg~" not in out


def test_file_argument_selects_only_that_file_in_parent_dir(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "selected.jpg", "jpg")
    write_file(dir_a / "skipped.jpg", "other")

    out = run_treeop(["--list-files", str(dir_a / "selected.jpg")], root)
    assert "selected.jpg" in out
    assert "skipped.jpg" not in out


def test_mixed_file_and_dir_arguments_apply_file_selection_per_dir(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    write_file(dir_a / "selected.txt", "shared-selected")
    write_file(dir_b / "selected-copy.txt", "shared-selected")
    write_file(dir_a / "unselected.txt", "shared-unselected")
    write_file(dir_b / "unselected-copy.txt", "shared-unselected")

    out = run_treeop(["--list-redundant", str(dir_a / "selected.txt"), str(dir_b)], root)
    assert "selected.txt" in out
    assert "selected-copy.txt" in out
    assert "unselected.txt" not in out
    assert "unselected-copy.txt" not in out


def test_list_files_verbose_prints_extension_stats(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "one.txt", "abc")
    write_file(dir_a / "two.txt", "defg")
    write_file(dir_a / "image.jpg", "jpeg")
    write_file(dir_a / "README", "plain")

    out = run_treeop(["--list-files", "-v", str(dir_a)], root)

    assert "extension-stats:" in out
    assert re.search(r"\.txt\s*:\s*2 files,\s*7 bytes", out)
    assert re.search(r"\.jpg\s*:\s*1 files,\s*4 bytes", out)
    assert re.search(r"\(none\)\s*:\s*1 files,\s*5 bytes", out)


def test_list_files_ionly_and_iexclude_filters_case_insensitively(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "PHOTO.JPG", "jpg")
    write_file(dir_a / "diagram.PNG", "png")
    write_file(dir_a / "note.TXT", "txt")
    write_file(dir_a / "PHOTO.JPG~", "backup")

    out = run_treeop(["--list-files", "--ionly", "*.jpg,*.png", "--iexclude", "*~", str(dir_a)], root)
    assert "PHOTO.JPG" in out
    assert "diagram.PNG" in out
    assert "note.TXT" not in out
    assert "PHOTO.JPG~" not in out


def test_invalid_min_size_greater_than_max_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    result = run_treeop_result(["--stats", "--min-size", "10", "--max-size", "5", str(dir_a)], root)
    assert result.returncode != 0
    assert "--min-size must be less than or equal to --max-size." in result.stdout


def test_break_hardlinks(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    root_dir = tmp_path / "root"
    sub_dir = root_dir / "sub"
    root_dir.mkdir()
    sub_dir.mkdir()

    file_a = root_dir / "hl.txt"
    file_b = sub_dir / "hl_link.txt"
    write_file(file_a, "hlink!")
    os.link(file_a, file_b)
    assert file_a.stat().st_ino == file_b.stat().st_ino

    out = run_treeop(["--break-hardlinks", str(root_dir)], root)
    assert "break-hardlinks:" in out
    assert file_a.stat().st_ino != file_b.stat().st_ino


def test_break_hardlinks_min_size(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    root_dir = tmp_path / "root"
    sub_dir = root_dir / "sub"
    root_dir.mkdir()
    sub_dir.mkdir()

    small_a = root_dir / "small.txt"
    small_b = sub_dir / "small_link.txt"
    large_a = root_dir / "large.txt"
    large_b = sub_dir / "large_link.txt"
    write_file(small_a, "hi")
    os.link(small_a, small_b)
    write_file(large_a, "large!")
    os.link(large_a, large_b)

    out = run_treeop(["--break-hardlinks", "--min-size", "5", str(root_dir)], root)
    assert "break-hardlinks:" in out
    assert small_a.stat().st_ino == small_b.stat().st_ino
    assert large_a.stat().st_ino != large_b.stat().st_ino


def test_list_hardlinks(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    root_dir = tmp_path / "root"
    sub_dir = root_dir / "sub"
    root_dir.mkdir()
    sub_dir.mkdir()

    file_a = root_dir / "hl.txt"
    file_b = sub_dir / "hl_link.txt"
    write_file(file_a, "hlink!")
    os.link(file_a, file_b)

    out = run_treeop(["--list-hardlinks", str(root_dir)], root)
    assert str(file_a) in out
    assert str(file_b) in out


def test_list_hardlinks_min_size(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    root_dir = tmp_path / "root"
    sub_dir = root_dir / "sub"
    root_dir.mkdir()
    sub_dir.mkdir()

    small_a = root_dir / "small.txt"
    small_b = sub_dir / "small_link.txt"
    large_a = root_dir / "large.txt"
    large_b = sub_dir / "large_link.txt"
    write_file(small_a, "hi")
    os.link(small_a, small_b)
    write_file(large_a, "large!")
    os.link(large_a, large_b)

    out = run_treeop(["--list-hardlinks", "--min-size", "5", str(root_dir)], root)
    assert str(small_a) not in out
    assert str(small_b) not in out
    assert str(large_a) in out
    assert str(large_b) in out


def test_list_dirs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = dir_a / "b"
    dir_b.mkdir(parents=True)
    write_file(dir_a / "file.txt", "hello")
    write_file(dir_b / "file.txt", "world")

    out = run_treeop(["--list-dirs", str(dir_a)], root)
    assert str(dir_a) in out
    assert str(dir_b) in out


def test_stats_after_break_hardlinks_no_warning(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    root_dir = tmp_path / "root"
    sub_dir = root_dir / "sub"
    root_dir.mkdir()
    sub_dir.mkdir()

    write_file(root_dir / "a.txt", "same")
    write_file(sub_dir / "b.txt", "same")

    run_treeop(["--hardlink-copies", "--min-size", "1", str(root_dir)], root)
    run_treeop(["--break-hardlinks", str(root_dir)], root)
    out = run_treeop(["--stats", str(root_dir)], root)
    assert "hardlinks outside root" not in out


def test_list_both(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "same.txt", "same")
    write_file(dir_b / "same.txt", "same")

    out = run_treeop(["--intersect", "--list-both", str(dir_a), str(dir_b)], root)
    assert "in-both:" in out
    assert "first:" in out
    assert "last:" in out


def test_unique_hash_len(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "a.txt", "one")
    write_file(dir_a / "b.txt", "two")

    out = run_treeop(["--get-unique-hash-len", str(dir_a)], root)
    match = re.search(r"unique-hash-len:\s+([0-9]+)", out)
    assert match
    assert int(match.group(1)) > 0


def test_size_histogram_max_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "small.txt", "ab")
    write_file(dir_a / "large.txt", "x" * 10)

    out = run_treeop(["--size-histogram", "4", "--max-size", "4", str(dir_a)], root)
    assert re.search(r":\s+1\s+2 bytes", out)
    assert "10 bytes" not in out


def test_size_histogram_min_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "small.txt", "ab")
    write_file(dir_a / "large.txt", "x" * 10)

    out = run_treeop(["--size-histogram", "4", "--min-size", "5", str(dir_a)], root)
    assert re.search(r":\s+1\s+10 bytes", out)
    assert "2 bytes" not in out


def test_invalid_size_histogram_fails_before_processing_dirs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    result = run_treeop_result(["--size-histogram", "0", str(dir_a)], root)
    assert result.returncode != 0
    assert "--size-histogram must be greater than 0." in result.stdout
    assert not (dir_a / ".dirdb").exists()


@pytest.mark.parametrize("interval, heading, expected_bins", [
    ("d", "day", [("2019-12-31", 1), ("2020-01-15", 1), ("2020-01-20", 1), ("2021-02-01", 1)]),
    ("m", "month", [("2019-12", 1), ("2020-01", 2), ("2021-02", 1)]),
    ("y", "year", [("2019", 1), ("2020", 2), ("2021", 1)]),
])
def test_date_histogram_intervals_and_extremes(tmp_path: Path, interval: str, heading: str, expected_bins):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "backup"
    dated = [
        ("oldest.txt", "2019-12-31T23:00:00+00:00", 5),
        ("january-a.txt", "2020-01-15T12:00:00+00:00", 10),
        ("january-b.txt", "2020-01-20T12:00:00+00:00", 15),
        ("newest.txt", "2021-02-01T01:02:03+00:00", 20),
    ]
    for name, timestamp, size in dated:
        path = tree / name
        write_file(path, "x" * size)
        seconds = datetime.fromisoformat(timestamp).timestamp()
        os.utime(path, (seconds, seconds))
    run_treeop(["--stats", str(tree)], root)
    metadata_seconds = datetime.fromisoformat("2035-06-07T08:09:10+00:00").timestamp()
    os.utime(tree / ".dirdb", (metadata_seconds, metadata_seconds))
    out = run_treeop(["--date-histogram", interval, str(tree)], root)
    assert f"date-histogram: {heading} (UTC)" in out
    assert re.search(rf"oldest-file: 2019-12-31 23:00:00\s+5 bytes\s+{re.escape(str(tree / 'oldest.txt'))}", out)
    assert re.search(rf"newest-file: 2021-02-01 01:02:03\s+20 bytes\s+{re.escape(str(tree / 'newest.txt'))}", out)
    for label, count in expected_bins:
        assert re.search(rf"^\s*{re.escape(label)}\s+{count} files\s+", out, re.MULTILINE)
    histogram = out.split(f"date-histogram: {heading} (UTC)\n", 1)[1]
    assert "2035" not in histogram  # .dirdb's mtime is not included.
    assert "#" in histogram


def test_date_histogram_compares_roots_and_honors_filters_and_treedb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    older, newer = tmp_path / "older", tmp_path / "newer"
    old_file = older / "photo.jpg"
    excluded = older / "ignore.txt"
    new_file = newer / "photo.jpg"
    for path, date in [(old_file, "2010-03-04T05:06:07+00:00"),
                       (excluded, "2030-01-01T00:00:00+00:00"),
                       (new_file, "2020-03-04T05:06:07+00:00")]:
        write_file(path, path.name)
        seconds = datetime.fromisoformat(date).timestamp()
        os.utime(path, (seconds, seconds))
    run_treeop(["--generate-treedb", str(older), str(newer)], root)
    out = run_treeop(["--date-histogram", "y", "--only", "*.jpg", str(older), str(newer)], root)
    sections = out.split("----------------------------------------")
    assert str(older) in sections[0] and "2010-03-04 05:06:07" in sections[0]
    assert "2030" not in sections[0]
    assert str(newer) in sections[1] and "2020-03-04 05:06:07" in sections[1]
    assert "2010" not in sections[1]


@pytest.mark.parametrize("interval", ["D", "week", "", "dm"])
def test_invalid_date_histogram_interval_fails_before_processing(tmp_path: Path, interval: str):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "backup"
    write_file(tree / "file.txt", "safe")
    result = run_treeop_result(["--date-histogram", interval, str(tree)], root)
    assert result.returncode != 0
    assert "interval must be exactly d, m, or y" in result.stdout + result.stderr
    assert not (tree / ".dirdb").exists()


def test_date_histogram_empty_tree(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "empty"
    tree.mkdir()
    out = run_treeop(["--date-histogram", "m", str(tree)], root)
    assert "oldest-file: (none)" in out
    assert "newest-file: (none)" in out
    assert "(no files with valid dates)" in out


def test_bufsize_readbench(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    out = run_treeop(["--readbench", "--bufsize", "4k", str(dir_a)], root)
    assert "bufsize:" in out


def test_lowercase_m_size_suffix(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    out = run_treeop(["--readbench", "--bufsize", "1m", str(dir_a)], root)
    assert "bufsize: 1 MB" in out


def test_max_hardlinks(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    file_a = dir_a / "same.txt"
    file_b = dir_b / "same.txt"
    write_file(file_a, "hello")
    write_file(file_b, "hello")

    out = run_treeop(["--hardlink-copies", "--min-size", "1", "--max-hardlinks", "1", str(dir_a), str(dir_b)], root)
    assert file_a.stat().st_ino != file_b.stat().st_ino
    assert re.search(r"hardlinks-created:\s+0", out)


def test_progress_width(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    out = run_treeop(["--progress", "--width", "10", str(dir_a)], root)
    assert "files:" in out


def setup_three_roots(tmp_path: Path):
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_c = tmp_path / "c"
    dir_a.mkdir()
    dir_b.mkdir()
    dir_c.mkdir()

    write_file(dir_a / "first_only_a.txt", "fa")
    write_file(dir_b / "first_only_b.txt", "fb")
    write_file(dir_c / "last_only.txt", "lc")
    write_file(dir_a / "shared.txt", "same")
    write_file(dir_c / "shared.txt", "same")
    write_file(dir_b / "shared2.txt", "same2")
    write_file(dir_c / "shared2.txt", "same2")

    return dir_a, dir_b, dir_c


def test_list_first_three_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a, dir_b, dir_c = setup_three_roots(tmp_path)
    out = run_treeop(["--intersect", "--list-first", str(dir_a), str(dir_b), str(dir_c)], root)
    assert "only-in-first:" in out
    assert str(dir_a / "first_only_a.txt") in out
    assert str(dir_b / "first_only_b.txt") in out
    assert str(dir_c / "last_only.txt") not in out


def test_list_last_three_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a, dir_b, dir_c = setup_three_roots(tmp_path)
    out = run_treeop(["--intersect", "--list-last", str(dir_a), str(dir_b), str(dir_c)], root)
    assert "only-in-last:" in out
    assert str(dir_c / "last_only.txt") in out
    assert str(dir_a / "first_only_a.txt") not in out
    assert str(dir_b / "first_only_b.txt") not in out


def test_extract_first_three_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a, dir_b, dir_c = setup_three_roots(tmp_path)
    dest = tmp_path / "out_first"
    run_treeop(["--intersect", "--extract-first", str(dest), str(dir_a), str(dir_b), str(dir_c)], root)
    assert (dest / "first_only_a.txt").exists()
    assert (dest / "first_only_b.txt").exists()
    assert not (dest / "last_only.txt").exists()
    assert not (dest / "shared.txt").exists()
    assert not (dest / "shared2.txt").exists()


def test_extract_last_three_roots(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a, dir_b, dir_c = setup_three_roots(tmp_path)
    dest = tmp_path / "out_last"
    run_treeop(["--intersect", "--extract-last", str(dest), str(dir_a), str(dir_b), str(dir_c)], root)
    assert (dest / "last_only.txt").exists()
    assert not (dest / "first_only_a.txt").exists()
    assert not (dest / "first_only_b.txt").exists()
    assert not (dest / "shared.txt").exists()
    assert not (dest / "shared2.txt").exists()


def test_list_redundant_alignment(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "small.txt", "hi")
    write_file(dir_b / "small_copy.txt", "hi")
    write_file(dir_a / "big.txt", "x" * 3000)
    write_file(dir_b / "big_copy.txt", "x" * 3000)

    out = run_treeop(["--list-redundant", str(dir_a), str(dir_b)], root)
    lines = [line for line in out.splitlines() if line.strip()]
    assert len(lines) == 4
    def hash_start(line: str) -> int:
        size_start = len(line) - len(line.lstrip(" "))
        size_end = line.find(" ", size_start)
        tail = line[size_end + 1:]
        return size_end + 1 + (len(tail) - len(tail.lstrip(" ")))

    starts = [hash_start(line) for line in lines]
    assert all(start == starts[0] for start in starts)


def test_list_redundant_min_size(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "small.txt", "hi")
    write_file(dir_b / "small_copy.txt", "hi")
    write_file(dir_a / "big.txt", "x" * 3000)
    write_file(dir_b / "big_copy.txt", "x" * 3000)

    out = run_treeop(["--list-redundant", "--min-size", "5", str(dir_a), str(dir_b)], root)
    assert "small.txt" not in out
    assert "small_copy.txt" not in out
    assert "big.txt" in out
    assert "big_copy.txt" in out


def supports_hardlinks(tmp_path: Path) -> bool:
    src = tmp_path / "hl_src"
    dst = tmp_path / "hl_dst"
    src.write_text("x", encoding="utf-8")
    try:
        os.link(src, dst)
    except OSError:
        return False
    return True


def test_hardlink_copies(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    file_a = dir_a / "same.txt"
    file_b = dir_b / "same.txt"
    write_file(file_a, "hello")
    write_file(file_b, "hello")

    out = run_treeop(["--hardlink-copies", "--min-size", "1", "--dry-run", str(dir_a), str(dir_b)], root)
    assert file_a.exists()
    assert file_b.exists()
    assert "Would hardlink" in out

    out = run_treeop(["--hardlink-copies", "--min-size", "1", str(dir_a), str(dir_b)], root)
    st_a = file_a.stat()
    st_b = file_b.stat()
    assert st_a.st_ino == st_b.st_ino
    assert re.search(r"hardlinks-created:\s+1", out)


def test_hardlink_copies_counts_each_removed_inode_once(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    root_dir = tmp_path / "root"
    root_dir.mkdir()

    source = root_dir / "source.bin"
    copy_a = root_dir / "copy-a.bin"
    copy_b = root_dir / "copy-b.bin"
    source.write_bytes(b"same-content")
    copy_a.write_bytes(b"same-content")
    os.link(copy_a, copy_b)
    now = time.time()
    os.utime(source, (now - 10, now - 10))
    os.utime(copy_a, (now, now))

    args = ["--hardlink-copies", "--min-size", "1", str(root_dir)]
    dry_run_out = run_treeop(["--dry-run", *args], root)
    assert re.search(r"hardlinks-created:\s+2", dry_run_out)
    assert re.search(r"removed-files:\s+1", dry_run_out)
    assert re.search(r"removed-bytes:\s+12 bytes", dry_run_out)

    out = run_treeop(args, root)
    assert source.stat().st_ino == copy_a.stat().st_ino == copy_b.stat().st_ino
    assert re.search(r"hardlinks-created:\s+2", out)
    assert re.search(r"removed-files:\s+1", out)
    assert re.search(r"removed-bytes:\s+12 bytes", out)


def test_hardlink_refresh_reuses_invocation_inode_hash(tmp_path: Path):
    if os.geteuid() == 0:
        pytest.skip("Root bypasses file read permissions")
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    file_a = dir_a / "same.bin"
    file_b = dir_b / "same.bin"
    file_a.write_bytes(b"same content")
    file_b.write_bytes(b"same content")
    now = time.time()
    os.utime(file_a, (now - 10, now - 10))
    os.utime(file_b, (now, now))
    run_treeop([str(dir_a), str(dir_b)], root)

    file_a.chmod(0)
    try:
        out = run_treeop(["--hardlink-copies", "--min-size", "1", str(dir_a), str(dir_b)], root)
    finally:
        file_a.chmod(0o644)

    assert file_a.stat().st_ino == file_b.stat().st_ino
    assert re.search(r"hardlinks-created:\s+1", out)


def test_same_filename_intersect(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "one.txt", "same")
    write_file(dir_b / "two.txt", "same")

    out = run_treeop(["--intersect", str(dir_a), str(dir_b)], root)
    assert re.search(r"shared-files:\s+2", out)

    out = run_treeop(["--intersect", "--same-filename", str(dir_a), str(dir_b)], root)
    assert re.search(r"shared-files:\s+0", out)


def test_same_filename_hardlink(tmp_path: Path):
    if not supports_hardlinks(tmp_path):
        pytest.skip("Filesystem does not support hardlinks")

    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    file_a = dir_a / "one.txt"
    file_b = dir_b / "two.txt"
    write_file(file_a, "same")
    write_file(file_b, "same")

    run_treeop(["--hardlink-copies", "--same-filename", str(dir_a), str(dir_b)], root)
    st_a = file_a.stat()
    st_b = file_b.stat()
    assert st_a.st_ino != st_b.st_ino


def test_same_filename_remove_copies(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "one.txt", "same")
    write_file(dir_b / "two.txt", "same")

    run_treeop(["--intersect", "--remove-copies", "--same-filename", str(dir_a), str(dir_b)], root)
    assert (dir_a / "one.txt").exists()
    assert (dir_b / "two.txt").exists()


def test_update_dirdb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "one")

    run_treeop([str(dir_a)], root)
    db_path = dir_a / ".dirdb"
    assert db_path.exists()
    out = run_treeop(["--list-files", str(dir_a)], root)
    first_hash = extract_hash(out, "file.txt")

    time.sleep(1.1)
    write_file(dir_a / "file.txt", "two")
    run_treeop(["--update-dirdb", str(dir_a)], root)
    assert db_path.exists()
    out = run_treeop(["--list-files", str(dir_a)], root)
    second_hash = extract_hash(out, "file.txt")
    assert second_hash != first_hash


def test_zero_permission_empty_file_uses_empty_hash(tmp_path: Path):
    if os.geteuid() == 0:
        pytest.skip("Root bypasses file read permissions")

    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()
    readable = tree / "readable-empty"
    unreadable = tree / "unreadable-empty"
    readable.touch()
    unreadable.touch()
    unreadable.chmod(0)
    try:
        out = run_treeop(["--list-files", str(tree)], root)
    finally:
        unreadable.chmod(0o600)

    assert extract_hash(out, "unreadable-empty") == extract_hash(out, "readable-empty")


def test_new_dirdb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "one")

    run_treeop([str(dir_a)], root)
    db_path = dir_a / ".dirdb"
    assert db_path.exists()
    out = run_treeop(["--list-files", str(dir_a)], root)
    first_hash = extract_hash(out, "file.txt")

    time.sleep(1.1)
    write_file(dir_a / "file.txt", "two")
    run_treeop(["--new-dirdb", str(dir_a)], root)
    assert db_path.exists()
    out = run_treeop(["--list-files", str(dir_a)], root)
    second_hash = extract_hash(out, "file.txt")
    assert second_hash != first_hash


def test_make_dirs_writable_for_new_dirdb(tmp_path: Path):
    if os.geteuid() == 0:
        pytest.skip("Root bypasses directory write permissions")

    root = Path(__file__).resolve().parents[1]
    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "one")
    dir_a.chmod(0o555)

    result = run_treeop_result([str(dir_a)], root)
    assert result.returncode != 0
    assert not (dir_a / ".dirdb").exists()

    run_treeop(["--make-dirs-writable", str(dir_a)], root)

    assert (dir_a / ".dirdb").exists()
    assert dir_a.stat().st_mode & 0o200


def test_remove_dirdb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = dir_a / "b"
    dir_b.mkdir(parents=True)
    write_file(dir_a / "file.txt", "one")
    write_file(dir_b / "file.txt", "two")

    run_treeop([str(dir_a)], root)
    assert (dir_a / ".dirdb").exists()
    assert (dir_b / ".dirdb").exists()

    run_treeop(["--remove-dirdb", str(dir_a)], root)
    assert not (dir_a / ".dirdb").exists()
    assert not (dir_b / ".dirdb").exists()


def test_remove_corrupt_dirdbs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    bad = tree / "a-bad"
    good = tree / "b-good"
    deep_bad = good / "deep-bad"
    write_file(bad / "file.txt", "bad")
    write_file(good / "file.txt", "good")
    write_file(deep_bad / "file.txt", "deep bad")
    run_treeop([str(tree)], root)
    (bad / ".dirdb").write_bytes(b"broken")
    (deep_bad / ".dirdb").write_bytes(b"also broken")

    out = run_treeop([
        "--remove-corrupt-dirdbs", "--dry-run", "--max-depth", "1", str(tree),
    ], root)

    assert f"Corrupt {bad / '.dirdb'}:" in out
    assert f"Would remove {bad / '.dirdb'}" in out
    assert str(deep_bad / ".dirdb") not in out
    assert "removed-corrupt-dirdbs: 1" in out
    assert (bad / ".dirdb").exists()
    assert (good / ".dirdb").exists()

    out = run_treeop(["--remove-corrupt-dirdbs", "-v", str(tree)], root)

    assert f"Removed {bad / '.dirdb'}" in out
    assert f"Removed {deep_bad / '.dirdb'}" in out
    assert "removed-corrupt-dirdbs: 2" in out
    assert not (bad / ".dirdb").exists()
    assert not (deep_bad / ".dirdb").exists()
    assert (tree / ".dirdb").exists()
    assert (good / ".dirdb").exists()


def test_normal_processing_regenerates_corrupt_dirdb(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    write_file(tree / "file.txt", "content")
    run_treeop([str(tree)], root)
    db_path = tree / ".dirdb"

    db_path.write_bytes(b"broken")
    out = run_treeop(["--list-files", str(tree)], root)
    assert f"Warning: Removing corrupt {db_path}:" in out
    assert "file.txt" in out
    assert db_path.read_bytes() != b"broken"

    db_path.write_bytes(b"broken again")
    out = run_treeop(["--update-dirdb", str(tree)], root)
    assert f"Warning: Removing corrupt {db_path}:" in out
    assert db_path.read_bytes() != b"broken again"

    out = run_treeop(["--list-files", str(tree)], root)
    assert "Warning: Removing corrupt" not in out
    assert "file.txt" in out


def test_remove_dirs_that_contain_file(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    failed = tree / "failed"
    nested = failed / "nested"
    failed_two = tree / "failed-two"
    good = tree / "good"
    nested.mkdir(parents=True)
    failed_two.mkdir(parents=True)
    good.mkdir(parents=True)
    write_file(failed / "BACKUP.FAILED", "stamp")
    write_file(nested / "BACKUP.FAILED", "nested stamp")
    write_file(failed_two / "OTHER.FAILED", "stamp")
    write_file(good / "data.txt", "keep")
    write_file(good / ".dirdb", "not a valid database")

    out = run_treeop([
        "--remove-dirs-that-contain-file", "*.FAILED",
        "--dry-run", "--progress", str(tree),
    ], root)

    assert f"Would remove dir {failed}" in out
    assert f"Would remove dir {failed_two}" in out
    assert f"Would remove dir {nested}" not in out
    assert "removed-dirs: 2" in out
    removal_lines = [line for line in out.splitlines() if line.startswith("Would remove dir ")]
    assert removal_lines == sorted(removal_lines)
    assert failed.exists()
    assert failed_two.exists()
    assert (good / ".dirdb").read_text(encoding="utf-8") == "not a valid database"

    out = run_treeop([
        "--remove-dirs-that-contain-file", "*.FAILED",
        "-v", str(tree),
    ], root)

    assert f"Removed dir {failed}" in out
    assert f"Removed dir {failed_two}" in out
    assert not failed.exists()
    assert not failed_two.exists()
    assert good.exists()
    assert not (tree / ".dirdb").exists()
    assert (good / ".dirdb").read_text(encoding="utf-8") == "not a valid database"


def test_remove_dirs_that_contain_file_is_standalone(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    tree.mkdir()

    result = run_treeop_result([
        "--remove-dirs-that-contain-file", "FAILED",
        "--stats", str(tree),
    ], root)

    assert result.returncode != 0
    assert "cannot be combined with other operations" in result.stdout


def test_remove_dirs_that_contain_file_respects_max_depth(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    shallow_failed = tree / "shallow-failed"
    deep_parent = tree / "deep-parent"
    deep_failed = deep_parent / "deep-failed"
    write_file(shallow_failed / "BACKUP.FAILED", "remove")
    write_file(deep_failed / "BACKUP.FAILED", "too deep")

    out = run_treeop([
        "--remove-dirs-that-contain-file", "BACKUP.FAILED",
        "--max-depth", "1", "--dry-run", str(tree),
    ], root)

    assert f"Would remove dir {shallow_failed}" in out
    assert str(deep_failed) not in out
    assert "removed-dirs: 1" in out
    assert shallow_failed.exists()
    assert deep_failed.exists()


def test_max_depth_limits_dirdb_tree_processing(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    tree = tmp_path / "tree"
    child = tree / "child"
    grandchild = child / "grandchild"
    write_file(tree / "root.txt", "root")
    write_file(child / "child.txt", "child")
    write_file(grandchild / "grandchild.txt", "grandchild")

    run_treeop(["--max-depth", "1", str(tree)], root)

    assert (tree / ".dirdb").exists()
    assert (child / ".dirdb").exists()
    assert not (grandchild / ".dirdb").exists()


def test_readbench(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_a.mkdir()
    write_file(dir_a / "file.txt", "hello")

    out = run_treeop(["--readbench", str(dir_a)], root)
    assert "total-files:" in out
    assert "total-dirs:" in out
    assert "total-size:" in out
    assert "bufsize:" in out
    assert "read-rate:" in out
    assert "elapsed:" in out


def test_remove_empty_dirs(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = dir_a / "b"
    dir_b.mkdir(parents=True)
    write_file(dir_b / "file.txt", "hello")

    run_treeop([str(dir_a)], root)
    assert (dir_b / ".dirdb").exists()

    os.remove(dir_b / "file.txt")
    out = run_treeop(["--remove-empty-dirs", str(dir_a)], root)
    assert "removed-dirs:" in out
    assert not dir_b.exists()


def test_remove_empty_dirs_after_remove_copies(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    write_file(dir_a / "file.txt", "same")
    write_file(dir_b / "file.txt", "same")

    run_treeop(["--intersect", "--remove-copies", "--remove-empty-dirs", "-v", str(dir_a), str(dir_b)], root)
    assert dir_a.exists()
    assert not dir_b.exists()


def test_remove_empty_dirs_dry_run(tmp_path: Path):
    root = Path(__file__).resolve().parents[1]
    bin_path = treeop_bin()
    if not bin_path.exists():
        return

    dir_a = tmp_path / "a"
    dir_b = dir_a / "b"
    dir_b.mkdir(parents=True)
    write_file(dir_b / "file.txt", "hello")

    run_treeop([str(dir_a)], root)
    os.remove(dir_b / "file.txt")
    out = run_treeop(["--remove-empty-dirs", "--dry-run", str(dir_a)], root)
    assert "removed-dirs:" in out
    assert dir_b.exists()
