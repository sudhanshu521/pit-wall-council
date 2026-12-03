-- =====================================================================
-- UNDERCUT RADAR — a second streaming agent for River Racing's pit wall
-- Catalog:  streamhouse-58ad5a07-env
-- Database: streamhouse-58ad5a07-cluster
-- Run each statement in its OWN cell, in order.
-- =====================================================================
-- Before this file: run walkthrough Section 1 step 2 (car_state), start
-- `uv run f1-race`, then Sections 2-3 (pit_strategy_agent, pit_decisions).
-- =====================================================================


-- ---------------------------------------------------------------------
-- STEP 1. undercut_alerts
-- Every 20s lap window: for each of the 21 rivals, look up their standing
-- AND car #88's standing at the same instant (two temporal joins on the
-- race_standings upsert table). Emit a row when a rival who was close to
-- #88 dives into the pit lane while #88 is still on its first set of tires.
-- ---------------------------------------------------------------------
CREATE TABLE `undercut_alerts` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH paired AS (
  SELECT
    t.event_time, t.lap AS tel_lap,
    m.`position` AS my_position, m.gap_to_leader_sec AS my_gap_to_leader, m.tire_compound AS my_compound,
    m.tire_age_laps AS my_tire_age, m.pit_stops AS my_pit_stops, m.last_lap_time_sec AS my_last_lap,
    r.car_number AS rival_car, r.driver AS rival_driver, r.team AS rival_team,
    r.`position` AS rival_position, r.gap_to_leader_sec AS rival_gap_to_leader,
    r.tire_compound AS rival_new_compound, r.in_pit_lane AS rival_in_pit
  FROM `car_telemetry` t
  CROSS JOIN UNNEST(CASE WHEN t.lap IS NOT NULL THEN ARRAY[1,4,16,63,14,10,44,55,81,30,18,77,12,31,87,27,23,6,5,22,7] ELSE ARRAY[0] END) AS g(rival)
  JOIN `race_standings` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF t.event_time AS m
    ON m.car_number = t.car_number
  JOIN `race_standings` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF t.event_time AS r
    ON r.car_number = g.rival
),
windowed AS (
  SELECT
    window_start, window_end, rival_car, rival_driver, rival_team, rival_new_compound,
    MAX(tel_lap) AS lap,
    MAX(my_position) AS my_position, MAX(my_gap_to_leader) AS my_gap_to_leader,
    MAX(my_compound) AS my_compound, MAX(my_tire_age) AS my_tire_age,
    MAX(my_pit_stops) AS my_pit_stops, MAX(my_last_lap) AS my_last_lap,
    MAX(rival_position) AS rival_position, MAX(rival_gap_to_leader) AS rival_gap_to_leader
  FROM TABLE(TUMBLE(TABLE paired, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  WHERE rival_in_pit = true
  GROUP BY window_start, window_end, rival_car, rival_driver, rival_team, rival_new_compound
)
SELECT
  lap, rival_car, rival_driver, rival_team, rival_new_compound, rival_position,
  -- A stop costs ~20s, so the rival's gap BEFORE the stop is roughly (gap now - 20).
  -- Negative = rival was AHEAD of #88 before stopping; positive = behind.
  ROUND(rival_gap_to_leader - my_gap_to_leader - 20, 1) AS pre_stop_gap_to_us_sec,
  my_position, my_compound, my_tire_age, my_pit_stops, my_last_lap,
  60 - lap AS laps_remaining
FROM windowed
WHERE lap > 0
  AND my_pit_stops = 0
  AND ABS(rival_gap_to_leader - my_gap_to_leader - 20) <= 8;


-- Check it (alerts start around lap 10 when Leclerc stops; Stop the cell after):
-- SELECT lap, rival_driver, rival_new_compound, pre_stop_gap_to_us_sec, my_position, my_tire_age FROM `undercut_alerts`;


-- ---------------------------------------------------------------------
-- STEP 2. undercut_agent
-- ---------------------------------------------------------------------
CREATE AGENT `undercut_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT: respond with exactly these 4 labeled lines in this order. Plain text only, no markdown.

Call: [COVER | HOLD]
Threat Level: [HIGH | MEDIUM | LOW]
Summary: [one sentence: who pitted, onto what, and what it means for car #88]
Reasoning: [2-3 sentences, cite the numbers you were given]

You are the undercut analyst on River Racing''s pit wall, 2026 British Grand Prix (Silverstone, 60 laps). Our car is #88, driver John Doe.
You are alerted the moment a rival who was running close to #88 enters the pit lane. Decide whether #88 should COVER (pit next lap to defend against the undercut) or HOLD (stay out).

HOW THE UNDERCUT WORKS IN THIS RACE:
- A pit stop costs about 20 seconds.
- Fresh tires are faster: SOFT loses ~0.12s per lap of age, MEDIUM ~0.08s, HARD ~0.02s.
- SOFT tires fall off a cliff after ~14 laps of age: each extra lap then costs ~0.5s more.
- So a rival on fresh tires gains roughly (our degradation per lap - theirs) every lap. The older our SOFTs, the faster they catch up.

DECISION RULES:
1. Threat: a rival that was AHEAD of us or within ~3s BEHIND us before stopping (pre_stop_gap_to_us_sec <= 3) is a direct threat. Further behind is a lower threat.
2. COVER when the threat is HIGH and our SOFTs are 10 or more laps old and there are 25 or more laps remaining.
3. HOLD when our tires are young (under 10 laps), when the rival is far behind, or when there are fewer than 25 laps left. Track position is worth defending; do not stop twice.
4. Never recommend anything other than COVER or HOLD.'
WITH ('max_iterations' = '5');


-- ---------------------------------------------------------------------
-- STEP 3. undercut_calls: run the agent on every alert
-- ---------------------------------------------------------------------
CREATE TABLE `undercut_calls` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  a.lap, a.rival_car, a.rival_driver, a.rival_new_compound, a.pre_stop_gap_to_us_sec,
  a.my_position, a.my_compound, a.my_tire_age,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Call:\*{0,2}\s*([A-Z]+)', 1)) AS radar_call,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Threat Level:\*{0,2}\s*([A-Z]+)', 1)) AS threat_level,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Summary:\*{0,2}\s*([^\n]+)', 1)) AS summary,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `undercut_alerts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ a,
LATERAL TABLE(AI_RUN_AGENT(
  `undercut_agent`,
  CONCAT(
    'RIVAL PIT ALERT: Lap ', CAST(a.lap AS STRING), ' of 60 | Laps remaining: ', CAST(a.laps_remaining AS STRING), '\n',
    'Rival: #', CAST(a.rival_car AS STRING), ' ', a.rival_driver, ' (', a.rival_team, ') just pitted onto ', a.rival_new_compound, '\n',
    'Rival gap to #88 before the stop: ', CAST(a.pre_stop_gap_to_us_sec AS STRING), 's (negative = rival was ahead)\n',
    'Rival position after the stop: P', CAST(a.rival_position AS STRING), '\n',
    '\nOUR CAR #88 (John Doe):\n',
    '  Position: P', CAST(a.my_position AS STRING), '\n',
    '  Tires: ', a.my_compound, ', ', CAST(a.my_tire_age AS STRING), ' laps old\n',
    '  Last lap time: ', CAST(ROUND(a.my_last_lap, 2) AS STRING), 's\n',
    '  Pit stops taken: ', CAST(a.my_pit_stops AS STRING)
  )
));


-- Check it:
-- SELECT lap, rival_driver, radar_call, threat_level, summary FROM `undercut_calls`;


-- =====================================================================
-- CHIEF STRATEGIST: the decision-maker over both specialist agents
-- Needs pit_decisions (walkthrough Section 3) AND undercut_calls (Step 3).
-- =====================================================================


-- ---------------------------------------------------------------------
-- STEP 4a. race_context: hard numbers per lap for the chief
--   #1 cars_inside_pit_loss : rivals less than 20s behind us = places we
--                             lose if we pit this lap
--   #2 pace_loss_3_laps_sec : our lap time now minus 3 laps ago
--                             (measured tire wear, not assumed)
-- Same 21-rival lookup as Step 1, one row per 20s lap window.
-- ---------------------------------------------------------------------
CREATE TABLE `race_context` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH paired AS (
  SELECT
    t.event_time, t.lap AS tel_lap, t.car_number,
    m.`position` AS my_position, m.gap_to_leader_sec AS my_gap, m.last_lap_time_sec AS my_last_lap,
    r.car_number AS rival_car, r.gap_to_leader_sec AS rival_gap
  FROM `car_telemetry` t
  CROSS JOIN UNNEST(CASE WHEN t.lap IS NOT NULL THEN ARRAY[1,4,16,63,14,10,44,55,81,30,18,77,12,31,87,27,23,6,5,22,7] ELSE ARRAY[0] END) AS g(rival)
  JOIN `race_standings` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF t.event_time AS m
    ON m.car_number = t.car_number
  JOIN `race_standings` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF t.event_time AS r
    ON r.car_number = g.rival
),
per_lap AS (
  SELECT
    window_start, window_end, window_time, car_number,
    MAX(tel_lap) AS lap,
    MAX(my_position) AS my_position,
    MAX(my_last_lap) AS my_last_lap,
    COUNT(DISTINCT CASE WHEN rival_gap > my_gap AND rival_gap < my_gap + 20 THEN rival_car END) AS cars_inside_pit_loss
  FROM TABLE(TUMBLE(TABLE paired, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  GROUP BY window_start, window_end, window_time, car_number
)
SELECT
  lap, my_position, my_last_lap, cars_inside_pit_loss,
  my_position + cars_inside_pit_loss AS projected_position_if_pit_now,
  ROUND(my_last_lap - LAG(my_last_lap, 3) OVER (PARTITION BY car_number ORDER BY window_time), 2) AS pace_loss_3_laps_sec
FROM per_lap
WHERE lap > 0;


-- Check it (Stop the cell after):
-- SELECT lap, my_position, cars_inside_pit_loss, projected_position_if_pit_now, pace_loss_3_laps_sec FROM `race_context`;


-- ---------------------------------------------------------------------
-- STEP 4. council_inputs: every moment a specialist raises a flag
--   (a) a lap where the undercut agent fired: both opinions side by side
--   (b) a lap where the tire agent wants to stop (PIT SOON / PIT NOW)
-- ...each joined to that lap's race_context numbers.
-- Inner joins and UNION ALL of append-only streams stay append-only,
-- which AI_RUN_AGENT requires.
-- ---------------------------------------------------------------------
CREATE TABLE `council_inputs` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT /*+ STATE_TTL('p' = '1h', 'u' = '1h', 'x' = '1h') */
  p.lap, p.`position`, p.tire_compound_current, p.tire_age_laps, p.anomaly_tire_temp_fl,
  p.suggestion AS tire_call, p.reasoning AS tire_reasoning,
  u.rival_driver, u.rival_new_compound, u.pre_stop_gap_to_us_sec,
  u.radar_call AS undercut_call, u.threat_level AS undercut_threat, u.reasoning AS undercut_reasoning,
  x.cars_inside_pit_loss, x.projected_position_if_pit_now, x.pace_loss_3_laps_sec, x.my_last_lap
FROM `pit_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ p
JOIN `undercut_calls` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ u ON p.lap = u.lap
JOIN `race_context` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ x ON p.lap = x.lap
UNION ALL
SELECT /*+ STATE_TTL('p' = '1h', 'x' = '1h') */
  p.lap, p.`position`, p.tire_compound_current, p.tire_age_laps, p.anomaly_tire_temp_fl,
  p.suggestion AS tire_call, p.reasoning AS tire_reasoning,
  CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS DOUBLE),
  CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING),
  x.cars_inside_pit_loss, x.projected_position_if_pit_now, x.pace_loss_3_laps_sec, x.my_last_lap
FROM `pit_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ p
JOIN `race_context` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ x ON p.lap = x.lap
WHERE p.suggestion IN ('PIT NOW', 'PIT SOON');


-- ---------------------------------------------------------------------
-- STEP 5. chief_strategist agent
-- ---------------------------------------------------------------------
CREATE AGENT `chief_strategist`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT: respond with exactly these 5 labeled lines in this order. Plain text only, no markdown.

Final Call: [BOX THIS LAP | BOX NEXT LAP | STAY OUT]
Confidence: [HIGH | MEDIUM | LOW]
Deciding Signal: [TIRE AGENT | UNDERCUT AGENT | BOTH AGREE]
Radio Message: [one short sentence the race engineer says to driver John Doe over team radio]
Reasoning: [2-3 sentences explaining how you weighed the two specialists]

You are the Chief Strategist on River Racing''s pit wall, 2026 British Grand Prix (Silverstone, 60 laps), car #88, driver John Doe.
Two specialist agents report to you:
- TIRE AGENT watches our car. It says STAY OUT, PIT SOON or PIT NOW. PIT NOW means a statistical anomaly detector flagged the front-left tire: a real failure risk.
- UNDERCUT AGENT watches rivals. When a nearby rival pits it says COVER (pit to defend position) or HOLD.
Either specialist may be missing (N/A) when it had nothing to report.

You also get hard RACE NUMBERS each lap:
- Cars inside pit loss: rivals less than 20s behind us. Pitting this lap costs us that many places.
- Projected position if we pit now.
- Pace loss over last 3 laps: our lap time now minus 3 laps ago. Above +0.8s means the tires are falling off the cliff; staying out is costing real time every lap.

HISTORICAL STRATEGY RESULTS (computed from the driver_race_history table, 198 races):
- John Doe (#88): SOFT->MEDIUM one-stop averaged +2.75 places over 4 races. Two-stop races averaged -3.5 to -4.0 places.
- All drivers: SOFT->MEDIUM +1.52 (54 races), MEDIUM->HARD +0.38, SOFT->HARD -0.49, any two-stop -0.56 to -3.56.
- Lesson: one clean stop wins. A MEDIUM tire lasts about 28 laps before its cliff, so pitting with more than ~32 laps remaining risks forcing a second stop.

HOW TO DECIDE, in priority order:
1. Safety first: tire agent PIT NOW always means BOX THIS LAP, whatever else is true.
2. Protect the one-stop: do not COVER an undercut if more than ~32 laps remain; a second stop has historically cost John 3.5+ places. Prefer STAY OUT and say so.
3. If the undercut agent says COVER with HIGH threat, 32 or fewer laps remain, and pace loss is above +0.8s, BOX THIS LAP.
4. Tire agent PIT SOON: BOX THIS LAP if pace loss is above +0.8s OR cars inside pit loss is 1 or fewer (a cheap stop); otherwise BOX NEXT LAP.
5. Otherwise STAY OUT.
Always quote the projected position and pace loss numbers in Reasoning. Say plainly when you overrule one specialist.'
WITH ('max_iterations' = '5');


-- ---------------------------------------------------------------------
-- STEP 6. chief_decisions: the final pit-wall call
-- COALESCE everything: CONCAT returns NULL if any argument is NULL.
-- ---------------------------------------------------------------------
CREATE TABLE `chief_decisions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  c.lap, c.`position`, c.tire_call, c.undercut_call, c.rival_driver,
  c.projected_position_if_pit_now, c.pace_loss_3_laps_sec,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Final Call:\*{0,2}\s*([^\n]+)', 1)) AS final_call,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Confidence:\*{0,2}\s*([A-Z]+)', 1)) AS confidence,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Deciding Signal:\*{0,2}\s*([^\n]+)', 1)) AS deciding_signal,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Radio Message:\*{0,2}\s*([^\n]+)', 1)) AS radio_message,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `council_inputs` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ c,
LATERAL TABLE(AI_RUN_AGENT(
  `chief_strategist`,
  CONCAT(
    'LAP ', CAST(c.lap AS STRING), ' of 60 | Car #88 John Doe | Position P', COALESCE(CAST(c.`position` AS STRING), '?'), '\n',
    'Tires: ', COALESCE(c.tire_compound_current, '?'), ', ', COALESCE(CAST(c.tire_age_laps AS STRING), '?'), ' laps old',
    ' | Front-left anomaly flagged: ', COALESCE(CAST(c.anomaly_tire_temp_fl AS STRING), 'false'), '\n',
    '\nTIRE AGENT says: ', COALESCE(c.tire_call, 'N/A'), '\n',
    '  Why: ', COALESCE(c.tire_reasoning, 'N/A'), '\n',
    '\nUNDERCUT AGENT says: ', COALESCE(c.undercut_call, 'N/A'), ' (threat ', COALESCE(c.undercut_threat, 'N/A'), ')\n',
    '  Rival: ', COALESCE(c.rival_driver, 'none'), ' pitted onto ', COALESCE(c.rival_new_compound, 'N/A'),
    ', pre-stop gap to us ', COALESCE(CAST(c.pre_stop_gap_to_us_sec AS STRING), 'N/A'), 's\n',
    '  Why: ', COALESCE(c.undercut_reasoning, 'N/A'), '\n',
    '\nRACE NUMBERS:\n',
    '  Laps remaining: ', CAST(60 - c.lap AS STRING), '\n',
    '  Cars inside pit loss (less than 20s behind): ', COALESCE(CAST(c.cars_inside_pit_loss AS STRING), 'unknown'), '\n',
    '  Projected position if we pit now: P', COALESCE(CAST(c.projected_position_if_pit_now AS STRING), '?'), '\n',
    '  Last lap time: ', COALESCE(CAST(ROUND(c.my_last_lap, 2) AS STRING), 'unknown'), 's\n',
    '  Pace loss over last 3 laps: ', COALESCE(CAST(c.pace_loss_3_laps_sec AS STRING), 'unknown'), 's'
  )
));


-- Demo query:
-- SELECT lap, tire_call, undercut_call, rival_driver, final_call, deciding_signal, radio_message FROM `chief_decisions`;
-- Demo query with the new numbers:
-- SELECT lap, tire_call, undercut_call, projected_position_if_pit_now, pace_loss_3_laps_sec, final_call, radio_message FROM `chief_decisions`;

-- Show judges where the chief's history numbers come from (#3):
-- SELECT stint_1_tire, stint_2_tire, stint_3_tire, COUNT(*) AS races, AVG(CAST(positions_gained AS DOUBLE)) AS avg_places_gained
-- FROM `driver_race_history` WHERE car_number = 88
-- GROUP BY stint_1_tire, stint_2_tire, stint_3_tire;
