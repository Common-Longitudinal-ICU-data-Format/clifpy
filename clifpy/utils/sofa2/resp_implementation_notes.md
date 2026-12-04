# Respiratory subscore — implementation notes

How `_resp.py` turns respiratory support, blood gases and SpO2 into the SOFA-2 respiratory subscore: how each gas is paired with an FiO2, where the support status comes from, how a window is scored, what the configuration parameters mean, and how the design compares with MIMIC-IV and with clifpy's respiratory waterfall. The scoring thresholds and footnotes themselves are in [`sofa2.md`](sofa2.md#respiratory-footnote-f).

## The approach in one paragraph

Every PaO2 (and every SpO2 below 98%) is paired with an FiO2 on the raw timeline, one measurement at a time. Each pairing is then scored on its own ratio and its own support status. A scoring window collects those scored events and takes the worst score. Nothing is aggregated before it is scored, and the pairing never sees a window boundary. The per-measurement step, `_resp_per_event()`, takes no window, so the same core can feed the windowed subscore today and a rolling or hourly output later.

## Pairing a gas with its FiO2

A gas takes the **most recent FiO2 charted at or before it**:

- **Anchored on the gas, backward only.** A PaO2 reflects the patient at the moment it was drawn, so it is never carried forward and never paired with an FiO2 set afterwards. FiO2 is a setting that persists until changed, so an earlier value is a fair estimate of the setting in effect at the gas.

- **No older than `pf_sf_expiry_hours`** (default 4 h), measured from when the FiO2 was **charted**. The FiO2 is forward-filled along the timeline, and each filled value carries its original charting time (`fio2_source_dttm`), so a value filled across many rows is still judged by its real age.

- **From the gas's own respiratory episode**, under the default `fio2_lookback_scope = 'same_episode'`. An FiO2 set on a nasal cannula says nothing about the ventilator a patient was intubated onto an hour later. A gas outside every episode (no device charted near it) may use an FiO2 that is also outside every episode.

A gas with no admissible FiO2 is **disregarded**, not scored as missing. The window is then scored from whichever of its other gases did pair. A window is empty only when none of its gases pairs and it has no usable S/F either.

```
08:00  nasal cannula, FiO2 0.40
11:00  intubated → imv, FiO2 not yet charted
11:30  PaO2 55
12:00  imv, FiO2 1.00
13:00  PaO2 80
```

Under `same_episode` the 11:30 gas has no FiO2 from the IMV episode and is disregarded. The 13:00 gas pairs with 1.00 (P/F 80, on IMV → 3) and scores the window.

## Support status comes from the episode, not the FiO2 row

`has_advanced_support` and `device_category` describe the device **in effect at the gas**: the latest device charted at or before it, within the gas's episode. They are not read off the row that happened to supply the FiO2. The two lookups answer different questions. FiO2 is a value that persists; support status is a state at a moment. Many rows record one without the other: flow-sheet rows often chart an FiO2 without repeating the device, or a device change before its first FiO2.

In the example above, under `fio2_lookback_scope = 'unconstrained'` the 11:30 gas pairs with the nasal-cannula 0.40 (P/F 137.5). Its support status is still IMV, so it scores 3 (≤ 150 with advanced support), not 2. A gas outside every episode has no known device and is treated as not on advanced support, which caps it at 2.

## Score each gas, then aggregate

Each event is scored against the P/F or S/F thresholds with its own support status; the window takes the **worst** score.

| Gas | P/F | Advanced support | Score |
|---|---|---|---|
| A | 68 | no | 2 (capped without support) |
| B | 120 | yes | 3 |

The window scores **3**. Taking the lowest ratio first and scoring it afterwards would pair 68 with A's support status and give 2, losing the ventilated gas that determines the score. Every reporting column (`pf_ratio`, `pao2_at_worst`, `fio2_at_worst`, the offsets, `device_category`) comes from the single event that decided the score. Ties go to the worse ratio, then the later event, so the printed ratio is always the one that produced the score.

Two window-level rules sit around the worst score:

- **Evidence tiers, before the worst score.** In-window P/F > in-window S/F > pre-window P/F > pre-window S/F. A window keeps only the events of the best tier it holds. Within the window's own events, footnote f applies: an S/F score never out-ranks an available P/F. A P/F from before the window does not suppress the window's own S/F, because the patient may have changed in between (extubation, for example).

- **ECMO, after the worst score.** ECMO overrides the window to 4 whether or not any gas paired.

**Window attachment.** A window takes the events inside it. Only when it has none does it fall back to the single most recent event of each ratio type up to `resp_lookback_hours` (default 6 h) before `start_dttm`. The lookback bounds the **gas**; its FiO2 may be older, up to `pf_sf_expiry_hours` before the gas.

## Respiratory episodes

An episode is a stretch of time over which the respiratory support configuration is treated as unchanged. It bounds the FiO2 forward-fill, gates which FiO2 a gas may use, and supplies the device in effect at a gas.

- A new episode starts when the `resp_episode_boundary` column changes (by default `device_category`), or after `resp_episode_expiry_hours` (default 14 h, the gap MIMIC-IV uses) with no charted device.

- Rows without a `device_category` carry no device information, so they do not take part in building episodes. A setting row charted between two device rows therefore cannot split an episode. Such rows are kept, placed in the episode that contains them, and their FiO2 or flow is used.

- Under the `mode_category` and `mode_name` boundaries, a missing or blank mode is unknown, never a change: a row with no mode stays in the current mode episode. By default, rows charted before the first mode of their parent episode (the device episode for `mode_category`, the `mode_category` episode for `mode_name`) join that mode (`resp_missing_mode_fill`).

- There is no device forward-fill. A patient extubated without a charted device change stays on `imv` for at most `resp_episode_expiry_hours` after the last ventilator row, and the episode then expires.

- A patient alternating between ventilator and trach collar genuinely changes support status, so each change starts a new episode.

- An episode with no following row ends `resp_episode_expiry_hours` after its last device row. A single charted device therefore still covers the period that follows it.

## FiO2 imputation

| Row | FiO2 |
|---|---|
| `fio2_set` charted | `fio2_set` |
| `room_air` | 0.21 |
| nasal cannula in effect, `lpm_set` 1–10 L/min | 0.24 at 1 L/min, +0.04 per L/min (`lpm_set` rounded half-to-even) |
| nasal cannula, `lpm_set` missing or outside 1–10 | NULL — no defensible estimate |
| any other device without `fio2_set` | NULL |

"Nasal cannula in effect" includes a flow setting charted without a device inside a nasal-cannula episode, because the row's own `lpm_set` is real evidence. Room air is imputed only on a row that itself says `room_air`: an empty row is not evidence of anything and must not make an old FiO2 look fresh.

Device and mode categories are first normalized to CLIF 3.0 slugs, so 2.1 and 3.0 data behave identically. Three data-quality guards follow:

- A `fio2_set` column whose median exceeds 1.0 is treated as a percentage and divided by 100, with a WARNING naming the number of hospitalizations affected. Any value then outside [0.20, 1.00] is impossible as an FiO2 and becomes NULL, with its count logged.

- Rows sharing a timestamp collapse to one, column by column and worst-wins: the highest FiO2, flow and PEEP, and the most supportive device with its mode. A site that charts the device and the settings as separate rows keeps both, and results never depend on row order.

- A nasal cannula charted with PEEP has its device cleared and left to inference.

A missing device is then inferred from the ventilator mode (`acvc`, `pressure_control`, `prvc`, `simv`, `volume_support`, `aprv` → `imv`; `ps_or_cpap` → `cpap`; `avaps`, a BiPAP mode → `nippv`), or from the rows on either side when both are `imv` (or both `nippv`). Ventilation is continuous between two ventilator rows; an empty row between two room-air rows is not evidence of room air. `t_piece` is a passive weaning circuit outside footnote g, so it infers nothing and is not advanced support.

## Parameters

| Parameter | Default | Values | Meaning |
|---|---|---|---|
| `pf_sf_expiry_hours` | 4 | hours | How old an FiO2 may be, at the gas, measured from when it was charted. |
| `resp_lookback_hours` | 6 | hours | How far before `start_dttm` a window with no events of its own may reach for a gas. |
| `resp_episode_boundary` | `device_category` | `none`, `device_category`, `mode_category`, `mode_name` | Which change starts a new episode. `mode_category` and `mode_name` nest under device: a device change always starts one. `none` never starts a new episode: one episode runs from the first charted device until `resp_episode_expiry_hours` after the last. |
| `resp_missing_mode_fill` | `forward_backward` | `forward_backward`, `forward` | How a missing mode is read under the mode-level boundaries. It never counts as a mode change. `forward_backward` lets rows charted before the first mode join it; `forward` keeps them as their own episode. No effect under `none` or `device_category`. |
| `resp_episode_expiry_hours` | 14 | hours, or `None` | Silence after which an episode ends even with the device unchanged. `None` lets an episode run until the device changes. |
| `fio2_lookback_scope` | `same_episode` | `same_episode`, `unconstrained`, `same_episode_else_flagged` | Whether the FiO2 must come from the gas's own episode. |

**Two families of time parameters.** `*_lookback_hours` is how far before a window boundary data may be reached for. `*_expiry_hours` is how long a value or a state stays trustworthy.

**On `fio2_lookback_scope`.** Episodes are contiguous, so every FiO2 charted between the start of a gas's episode and the gas belongs to that episode. The most recent admissible FiO2 is therefore a same-episode one whenever one exists. `unconstrained` and `same_episode_else_flagged` consequently pick the same FiO2: they fall back across an episode boundary only when the gas's own episode has none. `fio2_cross_episode` marks every pairing that crossed a boundary (always 0 under `same_episode`), and the window reports the flag of its score-deciding event.

**How the two expiries interact.** A gas pairs only with an FiO2 inside `pf_sf_expiry_hours` and, under `same_episode`, inside the same episode, so the tighter bound governs. `resp_episode_expiry_hours` additionally decides support status at the gas.

## Design alternatives compared

| | This implementation | MIMIC-IV (`bg.sql`, `ventilation.sql`, `sofa.sql`) | clifpy respiratory waterfall (`waterfall.py`) |
|---|---|---|---|
| FiO2 source | respiratory flow sheet (`fio2_set`) | blood-gas panel FiO2 from the same specimen, preferred; charted FiO2 within 4 h before the gas as fallback | respiratory flow sheet |
| Timeline | event times as charted | event times as charted, then an hourly grid | hourly scaffold rows inserted |
| Pairing | gas-anchored, backward, ≤ `pf_sf_expiry_hours` from charting, same episode by default | gas-anchored, backward, 4 h, no episode constraint on the FiO2 | values forward-filled onto the grid |
| Episodes | device change or 14 h of silence; device-less rows excluded | device change or 14 h gap; device-less rows dropped | hierarchical ids (`device_category` → … → `mode_name`) after a device forward-fill |
| Support status | device in effect at the gas | ventilation status at the gas (interval join) | — |
| Scoring order | score each gas, worst score per window | separate vent / no-vent ratio columns, scored per hour, worst over 24 h | — |
| FiO2 imputation | room air 0.21; nasal cannula 1–10 L/min | none | room air; numeric fill |
| Advanced support | imv, nippv, cpap, hfnc (SOFA-2 footnote g) | invasive ventilation (SOFA-1) | — |

MIMIC-IV's vent / no-vent columns solve the same problem as scoring each gas: a lower unventilated ratio must not mask a ventilated one. They require a column per gated class of support. Scoring each gas carries its full context, whatever the gating structure.

The waterfall's hourly scaffold re-stamps values onto grid hours. It suits densified timelines, but it erases the charting order this pairing rule depends on, which is why the SOFA-2 subscore ports the useful pieces of the waterfall (neighbour-based device inference, the PEEP check) rather than calling it.

## FiO2 source: alignment versus accuracy

MIMIC-IV prefers the FiO2 recorded on the blood-gas panel itself, which pairs with the PaO2 with zero time gap by construction. CLIF takes FiO2 from the respiratory flow sheet, which records the device setting as charted at the bedside and is generally the more accurate value; a panel FiO2 is often entered when the gas is run and can be stale or a form default. The two sources optimize different things: MIMIC-IV temporal alignment, CLIF value accuracy. Pairing logic is therefore the necessary cost of the more accurate source, not a workaround. Its residual error concentrates in sparsely charted patients, where gaps between gas and FiO2 are longest.

## Where this implementation departs from MIMIC-IV

- **The FiO2 value is episode-constrained.** MIMIC-IV constrains ventilation status at the gas but takes the FiO2 regardless of device. Here, by default, a gas does not use an FiO2 set on a different device. `fio2_lookback_scope = 'unconstrained'` reproduces MIMIC-IV's choice.

- **Advanced support is broader**, following SOFA-2 footnote g rather than SOFA-1.

- **FiO2 is imputed** for room air and nasal cannula; MIMIC-IV imputes none.

- **Single-row episodes are kept** and end `resp_episode_expiry_hours` after their row; MIMIC-IV discards single-row episodes.

- **Missing data is NULL internally** and 0 in `sofa2_total`. MIMIC-IV makes the same choice and gives the same reason: knowing when data is missing is useful.

## Limitations

- Footnote g's instruction to ignore transient changes within 1 hour is not implemented.

- The at-or-before rule is strict. An FiO2 charted minutes after a gas is not used, even when it shows the setting was unchanged.

- FiO2 is imputed only for room air and nasal cannula. Face masks and other devices need a charted `fio2_set`.

- Footnote h (ventilatory support unavailable or limited by a ceiling of treatment) cannot be operationalized from CLIF data.
