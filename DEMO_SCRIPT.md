# 2-minute demo script

**Record:** screen recording with the Flink SQL workspace (and the Pit Wall dashboard, if running).

---

**0:00–0:20: The problem**
> "An F1 pit wall makes a call every lap from many signals at once: our tires, every rival's strategy, the gap behind us, and history. One AI agent watching one car isn't enough. So I built a Pit Wall Council: three streaming agents running live inside Confluent Cloud Flink."

*Show:* README architecture diagram.

**0:20–0:50: The specialists**
> "The tire agent watches car 88's sensors, backed by Flink's built-in anomaly detection. The new undercut agent watches all 21 rivals at once. The moment a car running near us pits, it decides: cover or hold."

*Show:* `SELECT lap, rival_driver, radar_call, threat_level, summary FROM undercut_calls;`

**0:50–1:30: The Chief decides**
> "The Chief Strategist gets both opinions plus hard numbers: how many places we'd lose if we pit now, our measured tire wear, and 198 races of history. Here a rival pitted and the undercut agent said COVER. The Chief overruled it. Its radio call: *'Covering that undercut would drop us to P18 and force a second stop, which historically costs you 3.5 places. Hold P2.'* That's a live number and a historical fact in one decision. In this race the Chief overruled COVER ten times."

*Show:* `SELECT lap, tire_call, undercut_call, projected_position_if_pit_now, pace_loss_3_laps_sec, final_call, radio_message FROM chief_decisions;`
*Point at:* a row where `undercut_call = COVER` and `final_call = STAY OUT`.

**1:30–1:50: Safety wins**
> "On lap 24 the anomaly detector flags the front-left tire at 145 degrees. The tire agent says PIT NOW, and the Chief calls BOX THIS LAP immediately: *'John, box this lap, box this lap. Front-left anomaly confirmed, we're not gambling on a failure.'* Safety overrides strategy."

*Show:* the lap 24 row, read the `radio_message` aloud.

**1:50–2:00: Close**
> "All of this is SQL on Confluent Cloud: temporal joins across 22 cars, ML anomaly detection, and three chained streaming agents making a decision every lap."
