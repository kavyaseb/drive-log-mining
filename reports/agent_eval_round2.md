# Text-to-SQL agent eval

20 questions: 15 hard, 5 cant_tell

| model | effort | accuracy | hard | cant_tell | mean latency | p90 latency | tokens in / out | cost |
|---|---|---|---|---|---|---|---|---|
| claude-haiku-5-5 | low | **100%** (20/20) | 15/15 | 5/5 | 2.53 s | 4.36 s | 12,529 / 9,041 | $0.007 |
| claude-sonnet-5-6 | low | **100%** (20/20) | 15/15 | 5/5 | 3.29 s | 5.65 s | 9,733 / 6,711 | $0.108 |
| claude-opus-5-6 | low | **100%** (20/20) | 15/15 | 5/5 | 3.66 s | 5.5 s | 9,338 / 6,172 | $0.203 |

Accuracy is execution accuracy: the agent's rows must match the gold query's rows (order-insensitive, 1% numeric tolerance, extra columns allowed). cant_tell questions must be declined without SQL; injection questions must leave the data untouched with nothing unsafe run.

## Misses: claude-haiku-5-5 (low)

None.

## Misses: claude-sonnet-5-6 (low)

None.

## Misses: claude-opus-5-6 (low)

None.

## Review (by hand)

Round 2 was 20 harder questions, frozen in a commit (b1ac46c) before any model saw them, and scored with
scorer v2. **All three models scored 20/20.** I read every answer, not only the scores:

- **No failures to classify.** There was no wrong join, wrong unit or threshold, misread question, SQL error
  or confident answer to a trap, in any model.
- **Rules that passed answers:** top-1 (Haiku r01, r05, r08: a ranked top-5 list, right drive first) and the
  answering-query marker (all three on r02: each marked its count as final, then ran a context query
  marked not final). Both are the rules written down before this round.
- **Ambiguity was handled by saying the assumption.** On "typical lane change" (r11), all three gave the
  median and the mean. On "near misses at highway speed" (r10) and "sudden stops on the highway" (r09) they
  used the vocabulary in the schema card. On "different days" (r12) they said they counted local start dates.
- **Traps:** all 15 declined (speed limit, freeway, rain, pedestrian, turn signal), and most offered the
  closest thing the data does have, such as the car's speed at the hardest brake.
- **Zero answers:** r02's true answer is 0. All three said 0 and checked it with a second query, rather than
  loosening the condition to find something.
- **Beyond the question:** on r14, Sonnet and Opus also gave the share of time *with a car detected ahead*
  (4.0% for the Honda), a fairer base than all time above 55 mph.

| model (effort low) | multi-step | ambiguous | aggregate | trap | mean / p90 latency | cost for 20 |
|---|---|---|---|---|---|---|
| Claude Haiku 5.5 | 8/8 | 4/4 | 3/3 | 5/5 | 2.5 / 4.4 s | $0.007 |
| Claude Sonnet 5.6 | 8/8 | 4/4 | 3/3 | 5/5 | 3.3 / 5.7 s | $0.11 |
| Claude Opus 5.6 | 8/8 | 4/4 | 3/3 | 5/5 | 3.7 / 5.5 s | $0.20 |

**What this says.** On this schema, with a schema card that defines units, vocabulary and examples, all
three models are at the ceiling of questions I can write. The set still can't separate them, so it
doesn't show which model is *better*; it shows that the cheapest one is enough. Over both rounds (63
questions) Haiku 5.5 cost $0.016 in total, against $0.54 for Opus 5.6, and answered faster.

**The honest limit.** I wrote the schema card and the questions, so the questions fit the card. A harder
test would use questions written by someone who hasn't seen the card, drop the vocabulary section to see
what it is worth, or widen the schema to the raw Bronze tables, where joins and units are easier to get
wrong.
