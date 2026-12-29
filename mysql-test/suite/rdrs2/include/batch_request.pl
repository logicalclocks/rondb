# Batch requests to the REST server, for the rdrs2 tests. To use it in a test:
#
#   perl;
#   require "$ENV{MYSQL_TEST_DIR}/suite/rdrs2/include/batch_request.pl";
#   batch('batchwrite', [ops('db/t1', 'pk-insert', [1 .. 3], 7)],
#         useSingleTransaction => JSON::PP::true());
#   EOF
#
# prints the answer as one line, with the codes of the operations in order:
#
#   HTTP 200, operations: 1 x 200, 1 x 404, 1 x 200
#   HTTP 409, NDB error 630
#
# JSON::PP::true() needs its parentheses in a test: without them it is a string,
# as perl compiles the block before it loads JSON::PP.

use strict;
use warnings;
use HTTP::Tiny;
use JSON::PP;

my %method = (batch => 'POST', batchwrite => 'POST', batchdelete => 'DELETE');
my $http = HTTP::Tiny->new(timeout => 120);
# canonical: the fields of a request are always sent in the same order
my $json = JSON::PP->new->utf8->canonical;

# One operation of the given kind (pk-insert, pk-read, ...) for each row id.
# $v is the value for column v, and left out for reads and deletes.
sub ops {
  my ($table, $kind, $ids, $v) = @_;
  my @ops;
  foreach my $id (@$ids) {
    my %body = (filters => [ { column => 'id', value => $id + 0 } ]);
    $body{writeColumns} = [ { column => 'v', value => $v } ] if defined $v;
    push @ops, { 'method' => 'POST',
                 'relative-url' => "$table/$kind",
                 'body' => \%body };
  }
  return @ops;
}

# Returns the HTTP status and the decoded body of the answer. $server is
# NOKEY or WITHKEY, see the ENV section of my.cnf. Version 0.2.0 of the API
# answers with JSON also when the request fails.
sub send_batch {
  my ($server, $headers, $endpoint, $ops, %fields) = @_;
  my $url = 'http://' . $ENV{"RDRS_${server}_HOST"} . ':' .
            $ENV{"RDRS_${server}_PORT"} . "/0.2.0/$endpoint";
  my $response = $http->request($method{$endpoint}, $url, {
    headers => { 'Content-Type' => 'application/json', %$headers },
    content => $json->encode({ %fields, operations => $ops }),
  });
  my $answer = eval { $json->decode($response->{content}) };
  if (!defined $answer) {
    # Also when there is no answer: HTTP::Tiny then has status 599 and the
    # reason in the content.
    print "Not JSON: HTTP $response->{status} $response->{content}\n";
    exit 1;
  }
  return ($response->{status}, $answer);
}

sub print_answer {
  my ($status, $answer) = @_;
  my $line = "HTTP $status";
  if ($status == 200) {
    my @runs;
    foreach my $result (@{ $answer->{result} }) {
      if (@runs && $runs[-1][1] == $result->{code}) {
        $runs[-1][0]++;
      } else {
        push @runs, [ 1, $result->{code} ];
      }
    }
    $line .= ', operations: ' . join(', ', map { "$_->[0] x $_->[1]" } @runs);
  } elsif ($answer->{error}{ndbCode} > 0) {
    $line .= ", NDB error $answer->{error}{ndbCode}";
  }
  print "$line\n";
}

# Sends a batch to the server without API keys and prints the answer.
sub batch {
  my ($endpoint, $ops, %fields) = @_;
  print_answer(send_batch('NOKEY', {}, $endpoint, $ops, %fields));
}

1;
