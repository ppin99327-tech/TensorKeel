# R9 benchmark fixture stability investigation

Baseline R9 archive SHA256:
347791e41b9b85c8c105e1e2e285f9b548160340bf0192d3378e2d3480298fc5

Patch is test-only; SHA256:
2d81e70060d7bebf61d946248529a706a3a6e009930bfc6e7d56ea1d7be82ee4

Dry-run patch against exact untouched R9 succeeds. The original test's
first benchmark run asserted complete without reporting loss counts.
Twenty isolated repeats of its original exact fixture reproduced two
failures with real local_offer_dropped categories (one dropped 1, the
other dropped 2). Eighteen had all 4 succeeded. The original full
integration report did not preserve its failure categories, so this
reproduction does not identify the exact historical failure definitively.
It establishes a pacing-sensitive failure mode: 15 offered/s, concurrency
2, a synthetic SSE handler sends frames with 15ms sleeps, so real
scheduling delays can fill the two active slots. This is legitimate
benchmark drop behavior rather than a model-server error.

The success-path fixture now offers 4 requests at 8/s with 4 slots
and a more generous fixture-only deadline. Separate real overload,
HTTP 429, duplicate, partial stream and deadline drop checks are retained.
The real SSE test handles TCP coalescence honestly (an absent TPOT
sample cannot satisfy SLO). A deterministic combined-read parser test
explicitly confirms that all authoritative usage can succeed yet TPOT
is missing, SLO false, strict comparison false. A separate explicit
synthetic comparator input checks the positive guard branch.

Twenty fixed fixture repeats all completed (80/80 confirmed successes,
all 80 observed TPOT samples). Four targeted tests passed.
Production benchmark code, SLO algorithms, strict comparator,
admission policy, deadlines in operator config and overload reporting
are unmodified. No hardware or external services used.

See original-fixture-repeats.log, fixed-fixture-repeats.log and
fixed-fixture-tests.log for observations.
