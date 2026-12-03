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

## Run it

1. `uv run deploy` from [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse), lab 2.
2. In a Flink SQL workspace, run `0_base_lab.sql` Step A (`car_state`), then `uv run f1-race`, then Steps B and C.
3. Run `undercut_radar.sql` Steps 1, 2, 3, 4a, 4, 5, 6, each in its own cell.
4. Optional live dashboard: apply `pitwall-chief-panel.patch` to the quickstart repo (`git apply`), then `uv run f1-pitwall`. A **Chief Strategist · Team Radio** panel shows the final call, both specialists' votes, the projected position, tire wear, the latest radio message, and the undercut radar feed.
5. Or query directly:
   ```sql
   SELECT lap, tire_call, undercut_call, projected_position_if_pit_now, pace_loss_3_laps_sec,
          final_call, radio_message
   FROM `chief_decisions`;
   ```

## Known limits

- Joins match on lap number; if the simulator loops, rows from different races can mix. A `race_id` column would fix this.
- History statistics sit in the Chief's prompt rather than being looked up live. The next step is an agent tool that queries `driver_race_history`.
- The race is simulated. The tire anomaly at lap 24 is scripted by the lab; rival pit stops come from each car's fixed race plan.
