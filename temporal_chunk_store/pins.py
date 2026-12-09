"""Cross-process reader pins for the lock-free inspection entry.

A read-only inspector opens a committed snapshot and records the block files
its view references in ``readers/pin-<32hex>.json``.  It keeps an exclusive
``flock`` on that pin file for the whole lifetime of the view.  The writer
consults the registry when collecting unreferenced files:

* a pin whose lock is held by a live inspector keeps every named block alive
  (checkpoint rotation, compaction and writer restart all honor it);
* a pin whose lock can be acquired is stale -- its owner closed abnormally
  (SIGKILL, crash) or never finished opening -- and is removed.

Pinned blocks are ordinary ``block-<hex>`` files in the directory root, so
their logical length and file count stay inside the same 256 MiB /
2048-block budgets as every other managed file.  Pins never name WAL or
CURRENT state: an inspector reconstructs its whole snapshot at open and only
needs immutable block files afterwards.
"""
import fcntl
import json
import os
import re
import uuid
from pathlib import Path

from .format import canonical, reference

PIN_DIRNAME = 'readers'
PIN_PREFIX = 'pin-'
PIN_RE = re.compile(r'pin-[0-9a-f]{32}\.json\Z')
PIN_KIND = 'temporal-chunk-inspect-pin'
PIN_VERSION = 1


def pin_directory(directory):
    return Path(directory) / PIN_DIRNAME


def write_pin(directory, blocks, *, seq, floor):
    """Create a pin record and lock it.

    Returns ``(pin_path, fd)``; the caller must keep ``fd`` open for the
    view's lifetime and pass both to :func:`discard_pin`.  The record is
    durably written before the lock is taken, so a process killed between
    the two leaves a lock-free pin that collection reaps.
    """
    root = Path(directory)
    pin_dir = pin_directory(root)
    pin_dir.mkdir(parents=True, exist_ok=True)
    pin_path = pin_dir / f'{PIN_PREFIX}{uuid.uuid4().hex}.json'
    record = dict(kind=PIN_KIND, version=PIN_VERSION, pid=os.getpid(),
                  seq=seq, floor=floor, blocks=list(blocks))
    data = canonical(record)
    fd = os.open(pin_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError('short pin write')
            view = view[written:]
        os.fsync(fd)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            dir_fd = os.open(pin_dir, os.O_RDONLY | os.O_DIRECTORY)
        except OSError:
            dir_fd = -1
        if dir_fd >= 0:
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
    except BaseException:
        os.close(fd)
        try:
            pin_path.unlink()
        except FileNotFoundError:
            pass
        raise
    return pin_path, fd


def discard_pin(pin_path, fd):
    """Release a pin: unlink the record first, then drop the lock."""
    pin_path = Path(pin_path)
    if fd is not None:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass
    try:
        pin_path.unlink()
    except FileNotFoundError:
        pass
    _rmdir_if_empty(pin_path.parent)


def _rmdir_if_empty(pin_dir):
    try:
        Path(pin_dir).rmdir()
    except OSError:
        pass


def probe_pin(pin_path):
    """Inspect one pin.

    Returns the parsed record dict when a live owner holds the pin lock
    (EAGAIN on the non-blocking exclusive probe).  Returns ``None`` when the
    pin is stale: the probe acquired the lock and the record file was
    unlinked.  A locked pin whose body cannot be parsed returns ``{}`` so
    callers still count it as a live holder.
    """
    try:
        probe = os.open(pin_path, os.O_RDONLY)
    except FileNotFoundError:
        return None
    try:
        try:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            try:
                raw = os.read(probe, 1 << 20)
                record = json.loads(raw.decode('utf-8'))
            except (OSError, ValueError, UnicodeDecodeError):
                return {}
            return record if isinstance(record, dict) else {}
        # The probe lock was acquired: no live inspector owns this pin.
        try:
            Path(pin_path).unlink()
        except FileNotFoundError:
            pass
        _rmdir_if_empty(Path(pin_path).parent)
        return None
    finally:
        try:
            os.close(probe)
        except OSError:
            pass


def iter_pins(directory):
    """Yield ``(pin_path, record)`` for every pin; stale pins are reaped."""
    pin_dir = pin_directory(directory)
    if not pin_dir.is_dir():
        return
    try:
        names = sorted(p.name for p in pin_dir.iterdir())
    except OSError:
        return
    for name in names:
        if not PIN_RE.fullmatch(name):
            continue
        record = probe_pin(pin_dir / name)
        if record is not None:
            yield pin_dir / name, record


def live_pinned_blocks(directory):
    """Names of block files pinned by live inspector views."""
    live = set()
    for _, record in iter_pins(directory):
        blocks = record.get('blocks')
        if isinstance(blocks, list):
            live.update(b for b in blocks if isinstance(b, str) and reference(b, 'block'))
    return live


def live_pin_count(directory):
    """Number of pins currently held by live inspector views."""
    return sum(1 for _ in iter_pins(directory))
