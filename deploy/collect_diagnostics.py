"""Read-only, bounded diagnostics. Run on EC2; stdout contains redacted JSONL."""
from __future__ import annotations
import argparse
import json
import os
import re
import shlex
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

ROOT = Path('/home/ubuntu/sd-bot')
SERVICE = 'sd-bot.service'


def redact(text, secrets):
    for secret in secrets:
        if secret:
            text = text.replace(secret, '[REDACTED]')
    return re.sub(r'(?i)((?:api[_-]?key|api[_-]?secret|secret|passphrase|authorization|signature|OK-ACCESS-SIGN|SIGN)\s*[=:]\s*)([^\s,}\"\']+)', r'\1[REDACTED]', text)


def read_env(path):
    result = {}
    try:
        for line in path.read_text().splitlines():
            key, sep, value = line.strip().removeprefix('export ').partition('=')
            if sep and not key.startswith('#'):
                result[key.strip()] = ' '.join(shlex.split(value, comments=True))
    except FileNotFoundError:
        pass
    return result


def safe_path(value, fallback):
    path = Path(value or fallback)
    if not path.is_absolute():
        path = ROOT / path
    if not path.resolve().is_relative_to(ROOT.resolve()):
        raise ValueError('diagnostic state path outside deployment directory')
    return path


def collect(args):
    env = read_env(ROOT / '.env')
    secrets = [v for k,v in env.items() if len(v) >= 6 and any(t in k for t in ('KEY','SECRET','PASSPHRASE','API_HASH'))]
    def emit(kind, **fields):
        print(redact(json.dumps({'kind': kind, **fields}, ensure_ascii=False, default=str), secrets), flush=True)
    status = subprocess.run(['systemctl','show', SERVICE, '-p','ActiveState','-p','SubState','-p','InvocationID',
                             '-p','ExecMainStartTimestamp','-p','NRestarts'], capture_output=True, text=True, check=True).stdout
    emit('service', status=status, collected_at=datetime.now(timezone.utc).isoformat())
    command = ['journalctl', '-u', SERVICE, '--no-pager', '-o', 'json', '-n', str(args.max_lines + 1)]
    if args.scope == 'current':
        invocation = next((l.split('=',1)[1] for l in status.splitlines() if l.startswith('InvocationID=')), '')
        if not re.fullmatch('[a-f0-9]{32}', invocation):
            raise RuntimeError('service has no current invocation ID')
        command.append('_SYSTEMD_INVOCATION_ID=' + invocation)
    elif args.scope == 'recent':
        command += ['--since', f'{args.minutes} minutes ago']
    else:
        if not args.since or not args.until:
            raise ValueError('range scope requires since and until')
        dates = []
        for value in (args.since, args.until):
            parsed = datetime.fromisoformat(value.replace('Z','+00:00'))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            dates.append(parsed.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
        command += ['--since', dates[0], '--until', dates[1]]
    lines = subprocess.run(command, capture_output=True, text=True, check=True).stdout.splitlines()
    truncated = len(lines) > args.max_lines
    lines = lines[-args.max_lines:]
    counts = {'ERROR':0,'WARNING':0}
    # Preserve the whole selected window, with a separate match flag. Filtering
    # must not discard COMMON context or preceding balance/order events.
    for line in lines:
        entry = json.loads(line)
        raw = entry.get('MESSAGE','')
        try:
            record = json.loads(raw)
        except (ValueError, TypeError):
            record = {'message':raw}
        for level in counts:
            if record.get('level') == level or f' {level} ' in raw:
                counts[level] += 1
        match = (args.exchange == 'ALL' or record.get('exchange') in {args.exchange,'COMMON'})
        if args.signal_id is not None:
            match = match and (str(record.get('signal_id')) == str(args.signal_id) or bool(
                re.search(rf'(?:signal|message)(?:_id)?[=\" :]+{args.signal_id}(?!\d)', raw)))
        emit('log', timestamp=entry.get('__REALTIME_TIMESTAMP'), matches_filter=match, record=record)
    for name, variable, fallback in [('GATE','TRADING_STATE_FILE','live/trading_state.json'),
                                      ('OKX','OKX_STATE_FILE','live/okx_state.json')]:
        if args.exchange not in {'ALL', name}:
            continue
        path = safe_path(env.get(variable), fallback)
        def enabled(key, default='false'):
            return env.get(key, default).lower() in {'true','1','yes','on'}
        if name == 'OKX' and enabled('OKX_DEMO','true'):
            path = path.with_name(path.stem + '.demo.json')
        if not enabled(name + '_LIVE_TRADING'):
            path = path.with_name(path.stem + '.dryrun.json')
        if not path.exists():
            emit('state', exchange=name, exists=False)
            continue
        data = json.loads(path.read_text())
        signals = [s for s in data.get('signals',{}).values()
                   if (args.signal_id is None and s['status'] in {'ACTIVE','PARTIAL'}) or s['signal_id'] == args.signal_id]
        ids = {s['signal_id'] for s in signals}
        orders = [o for o in data.get('orders',{}).values() if o.get('signal_id') in ids]
        profit = data.get('profit_transfers',{})
        records = sorted(profit.get('records',{}).values(), key=lambda r: r.get('started_at',0))
        if args.signal_id is not None:
            records = [r for r in records if r['signal_id'] == args.signal_id]
        else:
            terminal = {'confirmed','no_transfer','unfilled'}
            records = ([r for r in records if r['phase'] not in terminal]
                       + [r for r in records if r['phase'] in terminal][-20:])
        profit = {**profit, 'records': {r['id']:r for r in records}}
        emit('state', exchange=name, signals=signals,
             order_count=len(orders), open_orders=[o for o in orders if o.get('status') == 'OPEN'],
             entry_submissions=data.get('entry_submissions',{}),
             amendments=data.get('entry_amendments',{}), market_exits=data.get('market_exits',{}),
             profit_transfers=profit)
    path = safe_path(env.get('EXECUTION_QUEUE_FILE'), 'live/execution_queue.sqlite3')
    if path.exists():
        db = sqlite3.connect('file:' + quote(str(path), safe='/') + '?mode=ro', uri=True)
        try:
            summary = db.execute('SELECT exchange,status,count(*) FROM jobs GROUP BY exchange,status').fetchall()
            jobs = db.execute("SELECT id,exchange,status,created,updated,error,progress FROM jobs "
                              "WHERE status != 'done' ORDER BY seq DESC LIMIT 100").fetchall()
            emit('queue', summary=summary, unfinished=jobs)
        finally:
            db.close()
    emit('summary', levels=counts, truncated=truncated, max_lines=args.max_lines,
         scope=args.scope, since=args.since, until=args.until, timezone='UTC')


def parser():
    p = argparse.ArgumentParser()
    p.add_argument('--scope', choices=['current','recent','range'], default='current')
    p.add_argument('--minutes', type=int, default=30)
    p.add_argument('--since', default='')
    p.add_argument('--until', default='')
    p.add_argument('--exchange', choices=['ALL','GATE','OKX'], default='ALL')
    p.add_argument('--signal-id', type=int)
    p.add_argument('--max-lines', type=int, default=5000)
    return p


if __name__ == '__main__':
    args = parser().parse_args()
    if not 1 <= args.max_lines <= 20000 or not 1 <= args.minutes <= 10080:
        raise ValueError('diagnostic range exceeds bounded limits')
    collect(args)

