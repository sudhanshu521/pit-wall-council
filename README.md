# Pit Wall Council: a multi-agent race strategist on Confluent Streaming Agents

Three AI agents run continuously inside Confluent Cloud Flink on live F1 telemetry. Two specialists watch different parts of the race. A third, the **Chief Strategist**, weighs both against hard race numbers and 198 races of history, then makes the final pit call and radios the driver.

## The problem

A pit wall makes a call every lap from many signals at once: our tires, every rival's strategy, the gap behind us, and what has worked before. A single-agent setup sees one car and one signal. Real strategy means reacting to *other cars* within seconds, and knowing when to **ignore** an alarm.

## Architecture

```
car_telemetry (2s) ─┐
                    ├─► car_state ──ML_DETECT_ANOMALIES──► TIRE AGENT ───────► pit_decisions ─┐
race_standings ─────┤   (20s lap windows)                  (pit_strategy_agent)              │
 (22 cars, upsert)  │                                                                         ├─► council_inputs ─► CHIEF STRATEGIST ─► chief_decisions
                    ├─► undercut_alerts ─────────────────► UNDERCUT AGENT ───► undercut_calls ┤                     (final call + team radio)
                    │   (21-rival lookup, rival pit stops) (undercut_agent)                   │
                    └─► race_context ─────────────────────────────────────────────────────────┘
                        (places lost if we pit now, measured tire wear)
driver_race_history (198 races) ──► strategy stats in the Chief's prompt
```

| Agent | Watches | Says |
|---|---|---|
| **Tire agent** (from the base lab) | Car #88 sensors plus an `ML_DETECT_ANOMALIES` tire-temperature flag | `STAY OUT` / `PIT SOON` / `PIT NOW` |
| **Undercut agent** (new) | All 21 rivals: fires when a car running near #88 pits | `COVER` / `HOLD` + threat level |
| **Chief Strategist** (new) | Both agents + race numbers + history | `BOX THIS LAP` / `BOX NEXT LAP` / `STAY OUT` + radio message |

## What makes the Chief's decisions reliable

1. **Places lost if we pit now**: counts rivals less than 20s (one pit stop) behind #88, giving a projected position after the stop.
2. **Measured tire wear**: #88's lap time now minus 3 laps ago, so the tire cliff is detected from data, not assumed.
3. **Strategy history** from `driver_race_history`: John Doe's SOFT→MEDIUM one-stop averaged **+2.75 places**; his two-stop races averaged **−3.5 to −4.0**.
4. **Priority rules**: safety (the anomaly) beats everything, then protect the one-stop, then undercut defence. The Chief must say when it overrules a specialist.

## Demo moments (every race)

| Laps | What happens |
|---|---|
| 10–15 | Leclerc, Hamilton, Verstappen and Norris pit. The undercut agent may say `COVER`; the Chief **overrules** it to protect the one-stop, citing history |
| 19–23 | The tire agent says `PIT SOON`. The Chief weighs measured tire wear against the places a stop costs |
| 24 | Front-left tire anomaly (~145°C). The Chief calls `BOX THIS LAP` because safety wins |

## Streaming techniques used

- **Lookup of all 21 rivals at once**: `CROSS JOIN UNNEST(ARRAY[...])` + two `FOR SYSTEM_TIME AS OF` temporal joins against the upsert `race_standings` table. This gives every rival's state and our own at the same instant without changing the simulator.
- **Lap windows**: `TUMBLE` windows aligned to the 20s simulated lap.
- **Built-in ML**: `ML_DETECT_ANOMALIES` for tire temperature.
- **Streaming agents**: `CREATE AGENT` + `AI_RUN_AGENT`, three agents chained.
- **Append-only design**: inner joins and `UNION ALL` of append streams keep everything insert-only, which `AI_RUN_AGENT` requires.
- **Null-safe prompts**: every `CONCAT` input wrapped in `COALESCE`, because one NULL would blank the whole prompt.

## Deploy it (about 20 minutes, mostly waiting)

Pit Wall Council runs on top of Confluent's [quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) F1 lab. Built and tested against commit `65ebf3db` (the patch also applies to current `master`).

### Prerequisites

- A Confluent Cloud account with a payment method added (new sign-ups get free credit). The org must be allowed to use Confluent-hosted models.
- `git`, [`uv`](https://docs.astral.sh/uv/), `terraform` and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) on your `PATH`.
- macOS or Linux shell for `install.sh` (on Windows, run the two `f1-sql` commands from step 3 by hand).

### 1. Deploy the base environment (~10 min)

```bash
git clone https://github.com/confluentinc/quickstart-streamhouse.git
git clone https://github.com/sudhanshu521/pit-wall-council.git
cd quickstart-streamhouse
confluent login          # only needed for SSO / Google sign-in accounts
uv run deploy            # choose 2 = Agentic Pit Decisions, Enter for a new environment, then y
```

### 2. Install Pit Wall Council (~2 min)

**Before** starting the race, from the `quickstart-streamhouse` folder:

```bash
../pit-wall-council/install.sh .
```

This applies `pitwall-chief-panel.patch` to the dashboard and creates all 10 Flink statements in order through the lab's own `uv run f1-sql --file` runner (no Console steps):

| File | Statements |
|---|---|
| `0_base_lab.sql` | `car_state`, `pit_strategy_agent`, `pit_decisions` (from the lab walkthrough) |
| `undercut_radar.sql` | `undercut_alerts`, `undercut_agent`, `undercut_calls`, `race_context`, `council_inputs`, `chief_strategist`, `chief_decisions` |

### 3. Run it

In two terminals inside `quickstart-streamhouse`:

```bash
uv run f1-race
```

```bash
uv run f1-pitwall        # opens http://localhost:8001
```

Rival pit stops begin around lap 10 (3 to 4 minutes in) and the tire anomaly comes at lap 24 (~8 minutes in). The **Chief Strategist · Team Radio** panel at the bottom of the dashboard shows the final call, both specialists' votes, the projected position if we pit, measured tire wear, the latest radio message and the undercut radar feed.

### 4. Verify

```bash
uv run f1-sql --exec "SELECT lap, tire_call, undercut_call, final_call, radio_message FROM chief_decisions"
```

Expect, within one race: `COVER` calls from the undercut agent overruled to `STAY OUT` by the Chief (laps 10 to 17), `BOX NEXT LAP` / `BOX THIS LAP` as the soft tires wear (laps 19 to 23), and `BOX THIS LAP` on the lap 24 anomaly.

### Manual alternative (Console SQL workspace)

Open a Flink SQL workspace on the environment and cluster `uv run deploy` printed, then paste each `CREATE` statement from `0_base_lab.sql` and `undercut_radar.sql` into its own cell, in file order. Start `uv run f1-race` after `car_state` shows Running.

### Tear down

```bash
uv run destroy
```

### Troubleshooting

- **`HIGH_STATE_OPERATOR_WITHOUT_TTL` / `MISSING_PARTITION_BY` warnings:** advisory only; the statement still runs. Both are already addressed in the SQL (`STATE_TTL` hint, `PARTITION BY car_number`).
- **`already exists` on rerun:** the objects are already there. Drop them (`DROP TABLE chief_decisions;` etc., in reverse order) or reuse them.
- **Agent columns are NULL:** check `raw_response`; if it's empty, run `DESCRIBE MODEL llm_textgen_model;` and confirm the org can use Confluent-hosted models.
- **No undercut rows:** the tables must exist before lap 10, or reset with `uv run f1-reset` and start the race again.

## Known limits

- Joins match on lap number; if the simulator loops, rows from different races can mix. A `race_id` column would fix this.
- History statistics sit in the Chief's prompt rather than being looked up live. The next step is an agent tool that queries `driver_race_history`.
- The race is simulated. The tire anomaly at lap 24 is scripted by the lab; rival pit stops come from each car's fixed race plan.
