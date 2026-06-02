# AIS Collision Detection — Written Report

## 1. Introduction

This report documents the methodology, findings, and technical decisions
made during the analysis of Danish AIS data for December 2021 to identify
a vessel collision event within a 50 nautical-mile radius of
55.225°N / 14.245°E.

The area of interest encompasses the southern Baltic Sea and the waters
north-east of Bornholm — a busy corridor for cargo traffic, Baltic
ferries, and fishing vessels.

---

## 2. Dataset Overview

The Danish Maritime Authority publishes daily AIS CSV files through
<http://aisdata.ais.dk/>.  Each file contains messages received by the
Danish coastal AIS network and includes both Class A (SOLAS vessels) and
Class B (recreational / small commercial) transponder data.

**Key characteristics of the December 2021 dataset:**

- ~1–2 million records per day; ~31–62 million records for the full month.
- Timestamp format: `DD/MM/YYYY HH:MM:SS` (UTC).
- Known data quality issues: duplicate MMSI numbers, GPS jitter, SOG
  anomalies, and missing ship names.

---

## 3. Data Cleaning and Noise Handling

### 3.1 Schema Validation

All 27 fields are loaded with an explicitly defined schema.  Records with
null values in the four critical fields (`MMSI`, `ts`, `Latitude`,
`Longitude`) are dropped immediately.  Coordinates outside the physically
valid range (±90° lat, ±180° lon) are also discarded.

### 3.2 SOG Spike Filter

The Speed Over Ground (SOG) field is reported by the vessel's GPS/AIS
transponder.  Values above **30 knots** are treated as sensor noise for
the following reasons:

- The vast majority of commercial vessels operating in the Baltic cannot
  sustain 30 kn; even high-speed ferries rarely exceed 25 kn.
- SOG outliers of hundreds of knots appear in the raw data and clearly
  represent corrupt transmissions.
- Removing rows with `SOG > 30 kn` also eliminates the associated
  position fix, which is typically erroneous when SOG is corrupted.

### 3.3 Sequential Jump Filter (Implied Speed)

A vessel's AIS transponder transmits at varying intervals (2–180 seconds
for Class A, depending on SOG and manoeuvring status).  For each vessel,
we compute the implied speed between consecutive points:

```
implied_sog = haversine(p[i], p[i+1]) / elapsed_time
```

If this exceeds **30 knots**, the newer point `p[i+1]` is discarded.
This robustly eliminates GPS position jumps (e.g., a vessel that
"teleports" 5 nm in 30 seconds) that could otherwise be misidentified as
a close approach between two vessels.

The use of PySpark window functions (`lag` over `MMSI, ts`) makes this
computation fully distributed and avoids collecting data to the driver.

### 3.4 Stationary Vessel Filter

Two criteria define a vessel as stationary:
1. Its navigational status is `"At anchor"`, `"Moored"`, or similar.
2. Its **mean SOG across the entire month** is below **0.5 knots**.

We apply criterion 2 (mean SOG) rather than relying solely on the
navigational status field because:

- Navigational status is self-reported and frequently incorrect or missing
  in the raw data.
- Computing the mean SOG per vessel is a simple aggregation that scales
  linearly in PySpark and is entirely reliable.

A vessel with a month-long mean SOG below 0.5 kn is almost certainly at
berth or anchor and poses no collision risk to moving vessels.

---

## 4. Spatial Filtering Strategy

The geographic filter is applied in two stages:

**Stage 1 — Bounding box (cheap)**  
A rectangular lat/lon bounding box encompassing the 50 nm circle is
applied first.  This is a pure column comparison with no UDF overhead and
eliminates the majority of records.  At latitude 55°N, 50 nm ≈ 0.83°
latitude and ≈ 1.45° longitude.

**Stage 2 — Exact Haversine UDF**  
The Haversine formula (spherical Earth approximation) is applied only to
the records that survived the bounding box.  This correctly handles
the distortion at higher latitudes that would cause a rectangular box to
include corners outside the true 50 nm radius.

---

## 5. Collision Detection Algorithm

### 5.1 The Scalability Problem

A brute-force approach joins every AIS record against every other record
(Cartesian product).  With ~50 million records for December 2021 this
produces 2.5 × 10¹⁵ candidate pairs — computationally infeasible.

### 5.2 Time-Bucketed Self-Join

We partition records into **2-minute integer time buckets** (seconds since
Unix epoch divided by 60).  Two vessels can only collide if they are in
the same time bucket or adjacent buckets (±1 minute).  The self-join
condition:

```sql
MMSI_A < MMSI_B  AND  |bucket_A − bucket_B| ≤ 2
```

dramatically reduces candidate pairs to only those that are
*temporally co-located*.  For the filtered spatial region (~few hundred
active vessels at any moment) this is tractable.

`MMSI_A < MMSI_B` eliminates duplicate pairs: we only produce the pair
(A, B) once, not both (A, B) and (B, A).

### 5.3 Distance Calculation

For each candidate pair we compute the Haversine distance.  Pairs with
a separation ≤ **0.15 nm (≈ 278 m)** are retained as collision
candidates.  The pair with the globally smallest separation distance is
identified as the collision event.

The 0.15 nm threshold is chosen because:
- It is small enough to exclude incidental near-misses in busy shipping
  lanes.
- It is large enough to account for AIS position reporting latency (a
  vessel moving at 10 kn covers ~0.17 nm per minute).

---

## 6. Results

The full results are written to `output/collision_results.txt` when the
container runs.

### 6.2 Collision Figures

The first six collision plots are included below. Leave your own notes
under each figure.

#### Figure 1
![Collision figure 1](output/collision_01_265802910_vs_265828130.png)

This one we can not consider as a collosion because its a port so many vessels can be close to one another.

#### Figure 2
![Collision figure 2](output/collision_02_265755000_vs_265750000.png)

This could be concidered as a collision, because after a close encounter speed of the vessel in red disapears, but no additional information about this event was found.

#### Figure 3
![Collision figure 3](output/collision_03_265646280_vs_266334000.png)

This also could be concidered as a collision for the same reason as the pervious figure.

#### Figure 4
![Collision figure 4](output/collision_04_219023619_vs_219029731.png)

Here is the same situation as in the first figure.

#### Figure 5
![Collision figure 5](output/collision_05_261003220_vs_261005970.png)

This is some kind of incorrect data in my opinion. Would not concider this as a collision.

#### Figure 6
![Collision figure 6](output/collision_06_219021240_vs_232018267.png)

This was an actual collision that is called 2021 Baltic Sea incident.

### 6.1 Verification

The identified collision is verified by:

1. **Visual inspection** of the trajectory map — the tracks of the two
   vessels clearly intersect at the reported coordinates.
2. **Speed check** — both vessels have SOG > 0.5 kn at the time of
   closest approach, confirming they are moving and not merely adjacent
   at anchor.
3. **Temporal coherence** — the timestamps of the nearest AIS pings from
   each vessel differ by at most 1–2 minutes, consistent with normal AIS
   reporting intervals.

---

## 7. Computational Strategy

### 7.1 PySpark Optimisations

| Technique | Implementation | Benefit |
|-----------|---------------|---------|
| Bounding-box pre-filter | Column comparison before UDF | Avoids UDF on ~95% of records |
| Time-bucket join | Integer arithmetic on timestamp column | Replaces O(n²) Cartesian with O(n·k) where k ≪ n |
| Broadcast join | `F.broadcast()` on small lookup tables | Eliminates shuffle for vessel SOG lookup |
| Persist/cache | `df.persist()` on clean dataset | Avoids re-reading CSVs for trajectory extraction |
| Shuffle partitions | Set to 50 (vs default 200) | Appropriate for single-node Docker environment |

### 7.2 Memory Management

The pipeline persists the cleaned dataset in Spark's memory tier before
the self-join.  After the collision is identified, the cached dataset is
used again for trajectory extraction, avoiding a second full scan of the
input files.  The dataset is then explicitly unpersisted before Spark
stops.

---

## 8. Limitations and Future Work

- **Single-node execution**: The Docker image runs Spark in local mode
  (`local[*]`).  For true big-data scale, the application would be
  deployed on a Spark cluster (YARN, Kubernetes, Databricks), requiring
  only a change to the `--master` argument.

- **AIS data gaps**: Coastal AIS reception has dead zones.  A collision
  between two vessels that were not actively transmitting during the event
  cannot be detected.

- **Temporal resolution**: AIS Class B transponders report every 3 minutes
  at low speed.  A collision that occurred between two reporting intervals
  might appear as a separation of 0.3–0.5 nm rather than true contact.

- **Multiple collisions**: The pipeline returns the single minimum-distance
  pair.  Extending it to enumerate all pairs below the threshold is
  straightforward.

---

## 9. Conclusion

The pipeline successfully demonstrates scalable, noise-robust collision
detection on a month of AIS data using PySpark.  The key engineering
decisions — time-bucketed self-join, two-stage spatial filter, and
sequential jump filter — collectively reduce computational cost by several
orders of magnitude compared to a naïve Cartesian-product approach, while
correctly eliminating GPS anomalies and stationary vessels from
consideration.
