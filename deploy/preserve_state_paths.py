"""Emit rsync filters for configured local state paths without exposing secrets."""
from pathlib import Path
import re
import shlex

root = Path('/home/ubuntu/sd-bot')
try:
    lines = (root / '.env').read_text().splitlines()
except FileNotFoundError:
    lines = []
for line in lines:
    key, sep, value = line.strip().removeprefix('export ').partition('=')
    if not sep or key not in {'TRADING_STATE_FILE','OKX_STATE_FILE','EXECUTION_QUEUE_FILE'}:
        continue
    value = ' '.join(shlex.split(value, comments=True))
    if not value:
        continue
    path = Path(value)
    if not path.is_absolute():
        path = root / path
    try:
        relative = path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        continue  # rsync cannot remove a state outside the deployment directory.
    if not re.fullmatch(r'[A-Za-z0-9_./-]+', relative):
        raise ValueError('state path contains unsupported rsync filter characters')
    print('- /' + relative)
    if key == 'EXECUTION_QUEUE_FILE':
        print('- /' + relative + '-wal')
        print('- /' + relative + '-shm')
