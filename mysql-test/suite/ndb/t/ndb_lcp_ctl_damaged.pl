#!/usr/bin/perl
# Reads and changes the LCP control files of one fragment for
# ndb_lcp_ctl_damaged.test, with the data node stopped, and for
# ndb_lcp_ctl_leftover.test, which also changes them under a running node
# while the starts of local checkpoints are stalled and none runs.
#
#   ndb_lcp_ctl_damaged.pl <op> <fs dir> <table id>[:<version>] <fragment id> [args]
#
# With a version, a well-formed file of another CreateTableVersion reads as
# absent: it belongs to a dropped table that had the same id, and Restore
# removes it as such (restore.cpp, "Found LCP control file from old table").
#
# none                   exits 1 unless both slots are absent: the
#                        fragment has no checkpoint of its own
# lcp_idle <cluster log> waits up to 120 s until the last local checkpoint
#                        started has completed (no fs, table or fragment)
# state                  prints "slot0=<state> slot1=<state>" and the count
#                        of damaged files
# lcpid                  prints the highest LcpId of a usable copy, else 0
# wait_lcp <lcpid>       waits up to 120 s for a usable copy with a higher
#                        LcpId (exit 1 on timeout)
# usable_slot            prints the slot of the usable copy with the
#                        highest LcpId
# save | restore         copies both slots to and from <file>.save
# rm <slot>              removes a slot
# zeros <slot>           writes zeros at the length of the other slot's file
# empty <slot>           writes a 0-byte file
# odd <slot>             writes the other slot's first 5000 bytes
# short <slot>           writes 5000 bytes that are no control file; needs
#                        no other copy
# badsum <slot>          writes the other slot's copy with a wrong checksum
# badparts <slot>        writes the other slot's copy with 16 parts too many
#                        or too few in its first part pair, the checksum
#                        fixed
# wrongid <slot> <from>  copies <from> into <slot> with TableId + 1000 and the
#                        checksum fixed
# invalid <slot>         sets ValidFlag 0 in place, the checksum fixed
# toonew <slot> <tid>:<version>  writes the usable control file of table
#                        <tid>, fragment 0, into <slot> as this fragment's
#                        (TableId, FragmentId and CreateTableVersion), with
#                        MaxGciWritten 0xFFFFFF00, the checksum fixed
# oldtable <slot> <tid>:<version>  as toonew, but with this table's version
#                        + 1 as CreateTableVersion: a usable control file of
#                        another table that had this table id, which its
#                        GCIs do not give away
use strict;
use warnings;

my ($op, $fs, $tid, $fid, @args) = @ARGV;
if ($op eq 'mark') {
  # mark <file> <mark file>: writes the file's current size to <mark file>
  open(my $fh, '>', $tid) or die "$tid: $!";
  print $fh (-s $fs // 0), "\n";
  close $fh;
  exit 0;
}
if ($op eq 'waitlog') {
  # waitlog <file> <pattern> <count> [<mark file>]: waits up to 300 s for
  # <count> lines, counting only past the size <mark file> holds
  my ($file, $pat, $want) = ($fs, $tid, $fid);
  my $from = 0;
  if (@args) {
    open(my $mh, '<', $args[0]) or die "$args[0]: $!";
    $from = <$mh>; close $mh; chomp $from;
  }
  for (1 .. 600) {
    my $n = 0;
    if (open(my $fh, '<', $file)) {
      seek($fh, $from, 0);
      while (<$fh>) { $n++ if /$pat/; }
      close $fh;
    }
    if ($n >= $want) {
      # The table id depends on id allocation: keep it out of the result.
      (my $shown = $pat) =~ s/tab\.\d+,/tab.<id>,/;
      print "seen $want: $shown\n";
      exit 0;
    }
    select(undef, undef, undef, 0.5);
  }
  print "timeout: fewer than $want lines of $pat\n";
  exit 1;
}
if ($op eq 'lcp_idle') {
  # lcp_idle <cluster log>: waits up to 120 s until the last local checkpoint
  # started has completed
  my $file = $fs;
  for (1 .. 240) {
    my ($started, $completed) = (0, 0);
    if (open(my $fh, '<', $file)) {
      while (<$fh>) {
        $started = $1 if /Local checkpoint (\d+) started/ && $1 > $started;
        $completed = $1 if /Local checkpoint (\d+) completed/ && $1 > $completed;
      }
      close $fh;
    }
    exit 0 if $completed >= $started;
    select(undef, undef, undef, 0.5);
  }
  print "timeout: a local checkpoint still runs\n";
  exit 1;
}
die "usage" unless defined $fid;
my $ver;
($tid, $ver) = split(/:/, $tid);
my $HDR = 180;  # sizeof(LCPCtlFile) - sizeof(PartPair)

sub path { my ($s) = @_; return "$fs/LCP/$s/T${tid}F${fid}.ctl"; }
sub slurp {
  my ($p) = @_;
  open(my $fh, '<:raw', $p) or return undef;
  local $/; my $b = <$fh>; close $fh; return $b // '';
}
sub spit {
  my ($p, $b) = @_;
  open(my $fh, '>:raw', "$p.tmp") or die "$p: $!";
  print $fh $b; close $fh or die; rename("$p.tmp", $p) or die "$p: $!";
}
sub word { my ($b, $off) = @_; return unpack('N', substr($b, $off, 4)); }
sub setword { my ($b, $off, $v) = @_; substr($$b, $off, 4) = pack('N', $v); }
sub fix_checksum {
  my ($b) = @_;
  my $npp = word($$b, 48 + 14 * 4);
  my $words = int(($HDR + 3 * $npp + 3) / 4);
  setword($b, 48, 0);
  my $x = 0;
  $x ^= $_ for unpack("N$words", $$b);
  setword($b, 48, $x);
}
sub state_of {
  my ($s) = @_;
  my $b = slurp(path($s));
  return ('absent') unless defined $b;
  my $len = length $b;
  return ('EMPTY') if $len == 0;
  return ('SHORT') if $len != 4096 && $len != 8192;
  return ('ZEROS') if $b !~ /[^\0]/;
  my $npp = word($b, 48 + 14 * 4);
  return ('BADSUM') if $npp > 2048;
  my $words = int(($HDR + 3 * $npp + 3) / 4);
  my $x = 0;
  $x ^= $_ for unpack("N$words", $b);
  return ('BADSUM') if $x;
  return ('BADMAGIC') if substr($b, 0, 8) ne 'NDBBCKUP';
  # The parts of all part pairs add up to all 2048 parts. A part pair is 3
  # bytes: bits 4-7 of the second and the third byte are its number of parts.
  return ('BADPARTS') if $HDR + 3 * $npp > $len;
  my $parts = 0;
  for my $i (0 .. $npp - 1) {
    my (undef, $p1, $p2) = unpack('C3', substr($b, $HDR + 3 * $i, 3));
    $parts += (($p1 >> 4) & 0xF) + ($p2 << 4);
  }
  return ('BADPARTS') if $parts != 2048;
  return ('WRONGID')
    if word($b, 56) != $tid || word($b, 60) != $fid;
  return ('absent') if defined $ver && word($b, 64) != $ver;
  my $valid = word($b, 52);
  return ($valid ? 'ok' : 'ok-invalid', word($b, 48 + 8 * 4));
}
# The highest LcpId of a usable copy and its slot, else (0, -1).
sub usable {
  my ($best, $slot) = (0, -1);
  for my $s (0, 1) {
    my ($st, $lcp) = state_of($s);
    ($best, $slot) = ($lcp, $s) if $st eq 'ok' && $lcp > $best;
  }
  return ($best, $slot);
}
sub other { return $_[0] == 0 ? 1 : 0; }

if ($op eq 'none') {
  my @st = map { join(':', state_of($_)) } (0, 1);
  exit 0 if $st[0] eq 'absent' && $st[1] eq 'absent';
  print "has a checkpoint: slot0=$st[0] slot1=$st[1]\n";
  exit 1;
} elsif ($op eq 'state' || $op eq 'damaged') {
  my @st = map { (state_of($_))[0] } (0, 1);
  my $damaged = grep { !/^(absent|ok|ok-invalid)$/ } @st;
  print "slot0=$st[0] slot1=$st[1] " if $op eq 'state';
  print "damaged=$damaged\n";
} elsif ($op eq 'lcpid' || $op eq 'usable_slot') {
  my ($best, $slot) = usable();
  print $op eq 'lcpid' ? "$best\n" : "$slot\n";
} elsif ($op eq 'wait_lcp') {
  my ($old) = @args;
  for (1 .. 240) {
    for my $s (0, 1) {
      my ($st, $lcp) = state_of($s);
      exit 0 if $st eq 'ok' && $lcp > $old;
    }
    select(undef, undef, undef, 0.5);
  }
  print "timeout waiting for an LCP above $old\n";
  exit 1;
} elsif ($op eq 'save' || $op eq 'restore') {
  for my $s (0, 1) {
    my ($from, $to) = $op eq 'save' ? (path($s), path($s) . '.save')
                                    : (path($s) . '.save', path($s));
    if (-e $from) { spit($to, slurp($from)); }
    else { unlink $to; }
  }
} elsif ($op eq 'lcpid_inc') {
  # mysqltest lines for the caller: the highest usable LcpId and its slot
  my ($best, $slot) = usable();
  print "let \$lcp_id= $best;\nlet \$usable= $slot;\nlet \$free= " .
        ($slot == 1 ? 0 : 1) . ";\n";
} elsif ($op eq 'move') {
  my ($from, $to) = @args;
  exit 0 if $from == $to;
  rename(path($from), path($to)) or die "move: $!";
} elsif ($op eq 'rm') {
  unlink path($args[0]);
} elsif ($op eq 'zeros') {
  my $len = length(slurp(path(other($args[0]))) // ("\0" x 4096));
  spit(path($args[0]), "\0" x $len);
} elsif ($op eq 'empty') {
  spit(path($args[0]), '');
} elsif ($op eq 'odd') {
  my $b = slurp(path(other($args[0]))) or die "no other copy";
  spit(path($args[0]), substr($b . ("\1" x 5000), 0, 5000));
} elsif ($op eq 'short') {
  spit(path($args[0]), "\1" x 5000);
} elsif ($op eq 'badsum') {
  my $b = slurp(path(other($args[0]))) or die "no other copy";
  setword(\$b, 48, word($b, 48) ^ 1);
  spit(path($args[0]), $b);
} elsif ($op eq 'badparts') {
  my $b = slurp(path(other($args[0]))) or die "no other copy";
  substr($b, $HDR + 2, 1) = chr(ord(substr($b, $HDR + 2, 1)) ^ 1);
  fix_checksum(\$b);
  spit(path($args[0]), $b);
} elsif ($op eq 'wrongid') {
  my ($slot, $from) = @args;
  my $b = slurp(path($from)) or die "no copy in $from";
  setword(\$b, 56, $tid + 1000);
  fix_checksum(\$b);
  spit(path($slot), $b);
} elsif ($op eq 'invalid') {
  my $b = slurp(path($args[0])) or die "no copy";
  setword(\$b, 52, 0);
  fix_checksum(\$b);
  spit(path($args[0]), $b);
} elsif ($op eq 'toonew' || $op eq 'oldtable') {
  my ($slot, $src) = @args;
  my ($dst_tid, $dst_ver) = ($tid, $ver);
  ($tid, $ver) = split(/:/, $src);
  my (undef, $src_slot) = usable();
  die "no usable copy of table $src" if $src_slot < 0;
  my $b = slurp(path($src_slot));
  ($tid, $ver) = ($dst_tid, $dst_ver);
  die "$op needs <id>:<version>" unless defined $ver;
  setword(\$b, 56, $tid);
  setword(\$b, 60, $fid);
  setword(\$b, 64, $op eq 'toonew' ? $ver : $ver + 1);
  setword(\$b, 48 + 7 * 4, 0xFFFFFF00);
  fix_checksum(\$b);
  spit(path($slot), $b);
} else {
  die "unknown op $op";
}
