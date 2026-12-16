#!/usr/bin/env python3
"""Read the signal and jam dumps a RonDB data node writes when it crashes.

The files are ndb_<node>_trace.log.<n> (thread 0) and
ndb_<node>_trace.log.<n>_t<thr> (the other threads) of one crash number <n>.
howto.md in this directory describes the method; this tool does the reading.

  ndb_trace.py threads <trace-file>
      Which blocks each thread of that crash hosts.
  ndb_trace.py crash <crashing-trace-file>
      The newest signal of the crashing thread and every signal of its
      transaction in all threads of the crash.
  ndb_trace.py trans <trace-file> <transid1> <transid2>
      Every signal of a transaction in all threads of the crash.
  ndb_trace.py sigs [-j] [-a] <trace-file> <regex>...
      The signals whose text matches all regular expressions, in full.
  ndb_trace.py jam [-C n] [--repo dir] <commit> <File.cpp> <line>...
      The source line and function of jam entries at a commit. A JAM line
      printed by this tool can be pasted as is.
  ndb_trace.py refs <ndbd-dir or trace-file>...
      Count LQHKEYREF by sender and error code, and other REF/abort signals.
  ndb_trace.py samerow [-v] <ndbd-dir or trace-file>...
      Transactions that touch one row (table, fragment, hash) more than once.

Trace files are untrusted input: run with python3 -I.
"""
import argparse
import collections
import glob
import os
import re
import subprocess
import sys

SEPARATOR = '--------------- Signal ----------------'

R_RECV = re.compile(r'^r\.bn: (\d+)(?:/(\d+))? "([^"]+)", r\.nodeId: (\d+).*'
                    r'r\.sigId: (\d+), gsn: (\d+) "([^"]+)", prio: (\S+)')
R_SEND = re.compile(r'^(?:s\.threadId: (\d+), s\.threadSigId: \S+, )?'
                    r's\.bn: (\d+)(?:/(\d+))? "([^"]+)", s\.proc: (\d+), '
                    r's\.sigId: (\d+)')
R_TRANS = [re.compile(r"transId1 = H'([0-9a-f]+) transId2 = H'([0-9a-f]+)"),
           re.compile(r"transId\(1, 2\): \(H'([0-9a-f]+), H'([0-9a-f]+)\)")]
R_LQH_ID = re.compile(r"ClientPtr = H'([0-9a-f]+) hashValue = H'([0-9a-f]+) "
                      r"tcBlockRef = H'([0-9a-f]+)")
R_LQH_FRAG = re.compile(r'FragId: (\d+) ReplicaNo: (\d+) LastReplica: (\d+) '
                        r'NextNodeId: (\d+)')
WRITES = ('Insert', 'Update', 'Delete', 'Write', 'Refresh')


def signals(path):
    """Yield (ordinal, lines) per signal, newest first; ordinal 1 is newest."""
    cur = None
    n = 0
    with open(path, 'r', errors='replace') as f:
        for line in f:
            line = line.rstrip('\n')
            if line.startswith(SEPARATOR):
                if cur is not None:
                    yield n, cur
                n += 1
                cur = []
            elif cur is not None:
                cur.append(line)
    if cur is not None:
        yield n, cur


def crash_files(path):
    """All thread files of the crash that the trace file belongs to."""
    d, name = os.path.split(os.path.abspath(path))
    base = re.sub(r'_t\d+$', '', name)
    out = []
    if os.path.exists(os.path.join(d, base)):
        out.append(('t0', os.path.join(d, base)))
    rest = glob.glob(os.path.join(glob.escape(d), glob.escape(base) + '_t*'))
    for p in sorted(rest, key=lambda p: int(p.rsplit('_t', 1)[1])):
        out.append(('t' + p.rsplit('_t', 1)[1], p))
    return base, out


def crashes(args):
    """Expand directories and files into (base, files) per crash."""
    seen = collections.OrderedDict()
    for a in args:
        if os.path.isdir(a):
            paths = glob.glob(os.path.join(glob.escape(a),
                                           'ndb_*_trace.log.[0-9]*'))
        else:
            paths = [a]
        for p in sorted(paths):
            base, files = crash_files(p)
            seen.setdefault((os.path.dirname(os.path.abspath(p)), base), files)
    return [(k[1], v) for k, v in seen.items()]


class Sig:
    def __init__(self, lines):
        self.lines = lines
        self.text = '\n'.join(lines)
        self.ok = False
        for l in lines:
            m = R_RECV.match(l)
            if m:
                (self.rblockno, self.rinst, self.rblock, self.rnode,
                 self.sigid, self.gsnno, self.gsn, self.prio) = m.groups()
                self.ok = True
                break
        self.sthr = self.sinst = None
        self.sblock = self.snode = self.ssigid = '?'
        for l in lines:
            m = R_SEND.match(l)
            if m:
                (self.sthr, _, self.sinst, self.sblock, self.snode,
                 self.ssigid) = m.groups()
                break

    def trans(self):
        for r in R_TRANS:
            m = r.search(self.text)
            if m:
                return m.group(1), m.group(2)
        return None

    def jam(self):
        """The jam of the signal on one line; ' || ' between packed signals."""
        parts = []
        cur = None
        for l in self.lines:
            if 'Jam content, OLDEST first' in l:
                cur = []
                parts.append(cur)
                continue
            if cur is None:
                continue
            s = l.strip()
            if s.startswith('SOURCE FILE'):
                continue
            if l.startswith('    ') and s and \
               not s.startswith(('-----', 'length:', 'Signal data')):
                cur.append(' '.join(s.split()))
            else:
                cur = None
        return ' || '.join(' | '.join(p) for p in parts if p)

    def body(self, keep_jam):
        if keep_jam:
            return [l for l in self.lines if l.strip()]
        out = []
        injam = False
        for l in self.lines:
            if 'Jam content, OLDEST first' in l:
                injam = True
                continue
            s = l.strip()
            if injam:
                if s.startswith('SOURCE FILE') or (
                        l.startswith('    ') and s and not
                        s.startswith(('-----', 'length:', 'Signal data'))):
                    continue
                injam = False
            if s:
                out.append(l)
        return out

    def lqhkeyreq(self):
        """Fields of an LQHKEYREQ, or None."""
        idm = R_LQH_ID.search(self.text)
        fr = R_LQH_FRAG.search(self.text)
        if not (idm and fr):
            return None
        d = {}
        d['client'], d['hash'], d['tcref'] = idm.groups()
        m = re.search(r"TcOpRec: H'([0-9a-f]+)", self.text)
        # The hash key in DBLQH is the TC operation record: TcOpRec when the
        # request comes from another DBLQH, else ClientPtr.
        d['tcop'] = (m.group(1) if m else d['client']).lstrip('0') or '0'
        d['sp'] = int(re.search(r"savePointId = H'([0-9a-f]+)",
                                self.text).group(1), 16)
        d['op'] = re.search(r'Operation: (\S+)', self.text).group(1)
        m = re.search(r'Flags: (.*?) ?ScanInfo', self.text)
        d['flags'] = m.group(1).strip() if m else ''
        d['tab'] = int(re.search(r'TableId: (\d+)', self.text).group(1))
        d['frag'], d['repl'], d['last'], d['next'] = map(int, fr.groups())
        return d

    def sender(self):
        s = self.sblock
        if self.sinst:
            s += '/' + self.sinst
        s += '@n' + self.snode
        if self.sthr is not None:
            s += ' thr' + self.sthr
        return s

    def summary(self, trans=None):
        recv = self.rblock + ('/' + self.rinst if self.rinst else '')
        head = 'sig %-10s %-10s <- %-20s (sig %s) %s' % (
            self.sigid, recv, self.sender(), self.ssigid, self.gsn)
        det = ''
        if self.gsn == 'LQHKEYREQ' and self.lqhkeyreq():
            d = self.lqhkeyreq()
            det = ('tcOp=%s hash=%s tcRef=%s sp=%d %s tab=%d frag=%d '
                   'repl=%d/%d next=%d [%s]' % (
                       d['tcop'], d['hash'], d['tcref'], d['sp'], d['op'],
                       d['tab'], d['frag'], d['repl'], d['last'], d['next'],
                       d['flags']))
        elif self.gsn in ('TCKEYREQ', 'TCINDXREQ'):
            op = re.search(r'Operation: (\S+), Flags:\s*(.*)', self.text)
            tab = re.search(r'tableId: (\d+)', self.text)
            ao = re.search(r"apiOperationPtr: H'([0-9a-f]+)", self.text)
            if op and tab and ao:
                det = 'apiOp=%s %s tab=%s [%s]' % (
                    ao.group(1).lstrip('0') or '0', op.group(1), tab.group(1),
                    op.group(2).strip())
        elif self.gsn == 'LQHKEYREF':
            w = self.data_words()
            if len(w) >= 6:
                det = 'tcOp=%s err=%d flags=%s' % (
                    w[1].lstrip('0') or '0', int(w[2], 16),
                    w[5].lstrip('0') or '0')
        elif self.gsn == 'PACKED_SIGNAL':
            det = '; '.join(self.packed(trans))
        elif self.gsn == 'SCAN_TABREQ':
            tab = re.search(r'tableId: (\d+)', self.text)
            det = 'tab=%s' % (tab.group(1) if tab else '?')
        else:
            w = self.data_words()
            det = ' '.join(w[:8])
        return head + '  ' + det

    def data_words(self):
        """The words of the first 'Signal data:' of the signal, or of a bare
        line of H' words when the signal has no printer."""
        words = []
        take = False
        for l in self.lines:
            s = l.strip()
            if s.startswith('Signal data:'):
                take = True
                s = s[len('Signal data:'):]
            elif take and not s.startswith("H'"):
                break
            elif not take and s.startswith("H'") and not words:
                take = True
            if take:
                words += [x[2:] for x in s.split() if x.startswith("H'")]
        return words

    def packed(self, trans):
        """Names of the packed signals, those of one transaction if given."""
        out = []
        name = None
        words = None
        items = []
        for l in self.lines:
            s = l.strip()
            m = re.search(r'r\.sn: "(\w+)"', s)
            if m:
                name = m.group(1)
                words = None
                continue
            if name and s.startswith('Signal data:'):
                words = [x[2:] for x in s.split() if x.startswith("H'")]
                items.append((name, words))
                continue
            if name and words is not None and s.startswith("H'"):
                words += [x[2:] for x in s.split() if x.startswith("H'")]
                continue
            if s.startswith('----'):
                if 'Packed signal' not in s:
                    name = None
                words = None
        for name, w in items:
            if trans and not (trans[0] in w and trans[1] in w):
                continue
            if name == 'LQHKEYCONF' and len(w) > 1:
                out.append('LQHKEYCONF tcOp=%s' % (w[1].lstrip('0') or '0'))
            elif name in ('COMMIT', 'COMPLETE', 'COMMITTED',
                          'COMPLETED') and w:
                # The first word is the receiver's operation record below
                # the four bits of the signal type: DBLQH's own record in
                # COMMIT and COMPLETE, DBTC's in COMMITTED and COMPLETED.
                out.append('%s op=%s' % (name, w[0][1:].lstrip('0') or '0'))
            else:
                out.append(name)
        return out


def cmd_threads(args):
    base, files = crash_files(args.file)
    print('crash %s' % base)
    for label, path in files:
        cnt = collections.Counter()
        total = 0
        for _, lines in signals(path):
            s = Sig(lines)
            if s.ok:
                total += 1
                cnt[s.rblock + ('/' + s.rinst if s.rinst else '')] += 1
        top = ', '.join('%s %d' % kv for kv in cnt.most_common(6))
        print('%-4s %5d signals: %s' % (label, total, top))


def print_trans(files, trans, with_jam):
    pat = re.compile(r'%s.{1,20}%s' % (re.escape(trans[0]),
                                       re.escape(trans[1])))
    for label, path in files:
        for n, lines in signals(path):
            s = Sig(lines)
            if not s.ok or not pat.search(s.text):
                continue
            print('%-4s #%-5d %s' % (label, n, s.summary(trans)))
            if s.gsn == 'LQHKEYREQ' or with_jam:
                jam = s.jam()
                if jam:
                    print('         JAM: ' + jam)


def cmd_crash(args):
    base, files = crash_files(args.file)
    newest = None
    for n, lines in signals(args.file):
        newest = Sig(lines)
        break
    if newest is None or not newest.ok:
        sys.exit('no signal found in %s' % args.file)
    print('== newest signal of %s' % os.path.basename(args.file))
    print('\n'.join(newest.body(True)))
    trans = newest.trans()
    if trans is None:
        print('\nThe newest signal carries no transaction id; use sigs or '
              'trans.')
        return
    print('\n== transaction %s %s in all threads of %s, newest first per '
          'thread' % (trans[0], trans[1], base))
    print_trans(files, trans, args.jam)


def cmd_trans(args):
    base, files = crash_files(args.file)
    print('== transaction %s %s in all threads of %s, newest first per thread'
          % (args.transid1, args.transid2, base))
    print_trans(files, (args.transid1.lower(), args.transid2.lower()),
                args.jam)


def cmd_sigs(args):
    regs = [re.compile(r) for r in args.regex]
    if args.all:
        _, files = crash_files(args.file)
    else:
        files = [('', args.file)]
    for label, path in files:
        for n, lines in signals(path):
            s = Sig(lines)
            if all(r.search(s.text) for r in regs):
                print('%s #%d' % (label, n) if label else '#%d' % n)
                print('\n'.join(s.body(args.jam)))
                print()


def git(repo, *argv):
    return subprocess.run(['git', '-C', repo] + list(argv), check=True,
                          stdout=subprocess.PIPE, text=True,
                          errors='replace').stdout


def cmd_jam(args):
    repo = args.repo or git(os.path.dirname(os.path.abspath(__file__)),
                            'rev-parse', '--show-toplevel').strip()
    tree = git(repo, 'ls-tree', '-r', '--name-only', args.commit, '--',
               'storage/ndb/src/kernel', 'storage/ndb/src/common',
               'storage/ndb/include').split('\n')
    cache = {}
    cur = None
    for tok in re.split(r'[\s|]+', ' '.join(args.entries)):
        if not tok:
            continue
        if re.search(r'\.(cpp|hpp|h|c)$', tok):
            cur = tok
            if cur not in cache:
                paths = [p for p in tree if os.path.basename(p) == cur]
                if len(paths) != 1:
                    print('%s: %s' % (cur, 'not found' if not paths else
                                      'ambiguous: ' + ', '.join(paths)))
                    cache[cur] = None
                else:
                    cache[cur] = git(repo, 'show', '%s:%s' % (
                        args.commit, paths[0])).split('\n')
            continue
        if cur is None:
            sys.exit('give a source file name before the line numbers')
        if tok.startswith('d'):
            print('%s: data %d' % (cur, int(tok[1:])))
            continue
        src = cache.get(cur)
        if src is None:
            continue
        line = int(tok)
        if line < 1 or line > len(src):
            print('%s:%d: beyond the end of the file at this commit' % (
                cur, line))
            continue
        # The function is the nearest Class::name( that starts a line above.
        # A closing brace in column 0 on the way up means the jam is not in
        # such a function (an inline function in a class body, mostly).
        func = '?'
        for i in range(line - 2, -1, -1):
            if src[i].startswith('}'):
                break
            m = re.match(r'^(?!\s)(?:.*?[\s*&])?((?:\w+::)+~?\w+)\s*\(',
                         src[i])
            if m:
                func = m.group(1)
                break
        print('%s:%d [%s] %s' % (cur, line, func, src[line - 1].strip()))
        if args.context:
            lo = max(1, line - args.context)
            hi = min(len(src), line + args.context)
            for i in range(lo, hi + 1):
                print('    %6d%s %s' % (i, '>' if i == line else ' ',
                                        src[i - 1]))


def cmd_refs(args):
    lqhref = collections.Counter()
    example = {}
    other = collections.Counter()
    for base, files in crashes(args.paths):
        for label, path in files:
            for n, lines in signals(path):
                s = Sig(lines)
                if not s.ok:
                    continue
                g = s.gsn
                if g == 'LQHKEYREF':
                    w = s.data_words()
                    if len(w) >= 6:
                        key = (s.rblock, s.sblock, int(w[2], 16), w[5])
                        lqhref[key] += 1
                        example.setdefault(key, '%s %s #%d' % (base, label,
                                                               n))
                elif g.endswith('REF') or 'FAIL' in g or g in (
                        'TCROLLBACKREP', 'TCROLLBACKREQ', 'ABORT', 'ABORTREQ',
                        'ABORTED'):
                    other[(s.rblock, g)] += 1
    print('== LQHKEYREF: count  receiver  sender  error  flags  (first seen)')
    for k, v in sorted(lqhref.items(), key=lambda kv: -kv[1]):
        print('%8d  %-6s %-7s %5d  %s  (%s)' % (v, k[0], k[1], k[2], k[3],
                                               example[k]))
    print('== other REF, failure and abort signals: count  receiver  signal')
    for k, v in sorted(other.items(), key=lambda kv: -kv[1]):
        print('%8d  %-8s %s' % (v, k[0], k[1]))


def cmd_samerow(args):
    total = collections.Counter()
    skipped = 0
    for base, files in crashes(args.paths):
        groups = collections.defaultdict(list)
        for label, path in files:
            for n, lines in signals(path):
                s = Sig(lines)
                if not s.ok or s.gsn != 'LQHKEYREQ':
                    continue
                d = s.lqhkeyreq()
                t = s.trans()
                if d is None or t is None:
                    continue
                # REDO log execution and copy fragment are not operations of
                # a user transaction: the node sends them to itself, or they
                # carry NrCopy.
                if 'NrCopy' in d['flags'] or (
                        s.sblock in ('DBLQH', 'DBQLQH') and
                        s.snode == s.rnode):
                    skipped += 1
                    continue
                d.update(label=label, n=n, node=s.rnode, snode=s.snode,
                         sblock=s.sblock, rblock=s.rblock, rinst=s.rinst,
                         sigid=s.sigid)
                groups[(t[0], t[1], d['tab'], d['frag'], d['hash'])].append(d)
        for key, recs in groups.items():
            # One operation is seen once per replica that is in the dump.
            ops = collections.OrderedDict()
            for r in sorted(recs, key=lambda r: (r['label'], -r['n'])):
                ops.setdefault((r['tcop'], r['sp'], r['op'], r['tcref']),
                               []).append(r)
            if len(ops) < 2:
                continue
            writes = [k for k in ops if k[2] in WRITES]
            cls = ('write+write' if len(writes) >= 2 else
                   'read+write' if writes else 'read+read')
            same_sp = len(set(k[1] for k in ops)) < len(ops)
            # Two writes took different replica chains if a replica position
            # is on different nodes or the chain lengths differ.
            differ = False
            wr = [ops[k] for k in writes]
            for i in range(len(wr)):
                for j in range(i + 1, len(wr)):
                    a = dict((r['repl'], r['node']) for r in wr[i])
                    b = dict((r['repl'], r['node']) for r in wr[j])
                    if wr[i][0]['last'] != wr[j][0]['last'] or any(
                            a[p] != b[p] for p in a if p in b):
                        differ = True
            total[(cls, 'same savepoint' if same_sp else 'other savepoint',
                   '/'.join(sorted(set(k[2] for k in ops))), key[2],
                   'DIFFERENT CHAINS' if differ else '')] += 1
            if differ or (args.verbose and (cls == 'write+write' or same_sp)):
                print('%s trans %s %s tab %d frag %d hash %s  %s%s' % (
                    base, key[0], key[1], key[2], key[3], key[4], cls,
                    '  DIFFERENT CHAINS' if differ else ''))
                for k, rs in ops.items():
                    for r in sorted(rs, key=lambda r: r['repl']):
                        print('    %-8s sp=%d tcOp=%s at %s/%s@n%s %s #%d <- '
                              '%s@n%s repl %d/%d [%s]' % (
                                  r['op'], r['sp'], r['tcop'], r['rblock'],
                                  r['rinst'], r['node'], r['label'], r['n'],
                                  r['sblock'], r['snode'], r['repl'],
                                  r['last'], r['flags']))
    print('== rows touched more than once by one transaction:')
    print('   count  kind         savepoints       operations  table')
    for k, v in sorted(total.items(), key=lambda kv: -kv[1]):
        print(('%8d  %-11s  %-15s  %s  %d  %s' % (
            v, k[0], k[1], k[2], k[3], k[4])).rstrip())
    print('(%d LQHKEYREQ of REDO log execution or copy fragment left out)'
          % skipped)


def main():
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest='cmd', required=True)

    c = sub.add_parser('threads')
    c.add_argument('file')
    c.set_defaults(func=cmd_threads)

    c = sub.add_parser('crash')
    c.add_argument('-j', '--jam', action='store_true',
                   help='print the jam of every signal, not only LQHKEYREQ')
    c.add_argument('file')
    c.set_defaults(func=cmd_crash)

    c = sub.add_parser('trans')
    c.add_argument('-j', '--jam', action='store_true')
    c.add_argument('file')
    c.add_argument('transid1')
    c.add_argument('transid2')
    c.set_defaults(func=cmd_trans)

    c = sub.add_parser('sigs')
    c.add_argument('-j', '--jam', action='store_true', help='keep the jam')
    c.add_argument('-a', '--all', action='store_true',
                   help='search all threads of the crash')
    c.add_argument('file')
    c.add_argument('regex', nargs='+')
    c.set_defaults(func=cmd_sigs)

    c = sub.add_parser('jam')
    c.add_argument('-C', '--context', type=int, default=0)
    c.add_argument('--repo')
    c.add_argument('commit')
    c.add_argument('entries', nargs='+')
    c.set_defaults(func=cmd_jam)

    c = sub.add_parser('refs')
    c.add_argument('paths', nargs='+')
    c.set_defaults(func=cmd_refs)

    c = sub.add_parser('samerow')
    c.add_argument('-v', '--verbose', action='store_true',
                   help='list write+write and same-savepoint groups')
    c.add_argument('paths', nargs='+')
    c.set_defaults(func=cmd_samerow)

    args = p.parse_args()
    args.func(args)


if __name__ == '__main__':
    try:
        main()
        sys.stdout.flush()
    except BrokenPipeError:
        # The output went to head or a pager that closed early.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(1)
