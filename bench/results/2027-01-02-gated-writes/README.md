# `gated` writes before 0.33

Three servers and a real S3-compatible bucket, on 2027-01-02. In a class with
[`writes = "gated"`](../../../docs/build/what-saved-means.md#gated-writes) an actor goes on with its next event while the
answers wait until the bucket has their writes. Three questions before it stops being a preview: what happens to the answers
when the bucket stops, how much memory they take, and whether a confirmed write survives two hours of killed servers.

## The bucket stops for a minute, five times

[`trouble.py`](../../kill/trouble.py), with [these gates](../../kill/PLAN.md#the-bucket-stops-under-gated-answers-the-gates): full
load on 360 actors, and for 60 s no write of an actor reaches the bucket. Three times the uploads hang, once the bucket refuses each,
and once a node is killed as well.

| | 0.32.1 | 0.33, first run | 0.33, mended |
| --- | --- | --- | --- |
| Confirmed writes, and how many were lost | 94,222, none | 84,144, none | 82,558, none |
| Answers told before their write was saved | None | None | None |
| Most bytes of answers that one node held | 92.5 MiB | 64.0 MiB | 64.0 MiB |
| Every actor takes writes again after | 9.6 to 14.0 s | 10.3 to 14.7 s | 10.2 to 23.1 s |
| First answer of the killed node | 18.7 s | 13.3 s | 17.9 s |
| Answers that broke off on a node that lived | None | **1** | None |
| Verdict | [PASS](verdict-trouble-0.32.1.txt) | [**FAIL**](verdict-trouble-first.txt) | [PASS](verdict-trouble.txt) |

**The memory.** Since 0.33 a request takes its room before it runs, so a node never holds more than 64 MiB of answers. In 0.32.1 the
events that already ran could still add theirs.

**The failure.** One caller got the status and headers of its answer, and 21 s later a broken connection. Its write was saved. The end of
the answer waited for the writes of later requests to the same actor, and those never reached the bucket. The fault is as old
as the mode (0.31.0), and 0.32.1 can have it too. Since the repair each answer waits for its own request alone. One broken answer among so
many is rare, so a run without one proves little. Two tests in the repository bring it about every time without the repair.

**What the figures do not show.** Each column is one run. The servers also ran two small live apps. The writes per second in the verdicts are no
measurement of speed: a test between two outages lasts 12 s.

## Two hours, a server killed every four minutes

[`gated.py`](../../kill/gated.py), as in the [kill test of 0.32.0](../2027-01-01-v0.32.0-kill-test/README.md) but three times as long, with the
0.33 work: four ledgers with 32 callers each and 20 with one. [**PASS**](verdict-kills.txt).

- **1,012,736 confirmed writes, none lost,** and no answer told before its write was saved.
- **All 29 SIGKILLs hit a node that held answers,** 64 to 132 of them.
- **After a kill every ledger was read again within 17 to 37 s** ([each kill](kills.csv)), half of the time within 29 s. The longest request
  took 9.6 s.
- **Fewer writes a second than on the day before,** for the older version too. Nine minutes each on this day: a busy ledger wrote 39 times a
  second with 0.32.0, 35 with 0.32.1 and 37 with the 0.33 work. On 2027-01-01 it was 67 to 70 with 0.32.0. So it is the day, not the version.
