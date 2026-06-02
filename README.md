# AIS Vessel Collision Detector

Identifies two vessels that experienced the closest physical proximity
(collision event) within a **50 nautical-mile radius** of
**55.225°N / 14.245°E** during **December 2021**, using Danish AIS data.

Built with **PySpark** for scalable big-data processing, fully containerised
with **Docker**.

---

## Quick Start

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd ais-collision
```

### 2. Download the AIS data

Place the raw Danish AIS CSV files for December 2021 in the `./data/`
directory.

Visit <http://aisdata.ais.dk/>, navigate to the 2021-12 archive and
download the daily CSV files.  Place all files (named like
`aisdk-2021120*.csv`) into `./data/`.

The CSV files follow this header schema:
```
# Timestamp,Type of mobile,MMSI,Latitude,Longitude,Navigational status,
ROT,SOG,COG,Heading,IMO,Callsign,Name,Type of ship,Cargo type,Width,
Length,Type of position fixing device,Draught,Destination,ETA,
Data source type,A,B,C,D
```

### 3. Build the Docker image

```bash
docker compose build
```

### 4. Run the detector

```bash
docker compose up
```

### 5. Results

After execution the `./output/` directory will contain:

| File | Description |
|------|-------------|
| `collision_results.txt` | MMSI numbers, vessel names, timestamp, and coordinates of the collision event |
| `collision_trajectory_map.png` | Map image of both vessels' trajectories for ±10 minutes around the collision (GeoPandas + Contextily basemap) |
| `collision_sog_timeline.png` | Speed-over-ground plot for both vessels during the 20-minute window |

---

## Architecture & Methodology

### Data Flow

```
Raw CSV files (./data/)
        │
        ▼
┌──────────────────────┐
│  1. Load + Schema    │  PySpark CSV reader with explicit schema
│     Enforcement      │  Timestamp parsing ("dd/MM/yyyy HH:mm:ss")
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  2. Timeframe Filter │  Keep only December 2021 records
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  3. GPS Noise        │  (a) SOG spike filter: drop rows with SOG > 30 kn
│     Removal          │  (b) Sequential jump filter: compute implied speed
│                      │      between consecutive AIS pings per vessel;
│                      │      drop points implying speed > 30 kn
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  4. Spatial Filter   │  Bounding-box pre-filter → exact Haversine UDF
│     (50 nm radius)   │  Centre: 55.225°N, 14.245°E
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  5. Stationary       │  Per-vessel mean SOG; drop vessels with
│     Vessel Filter    │  mean SOG < 0.5 kn (anchored / at berth)
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  6. Time-bucketed    │  Assign 2-minute integer buckets to every row and
│     aggregation      │  aggregate to a single position per vessel per bucket.
│                      │  The driver collects the aggregated table and
│                      │  searches each bucket for close pairs using a
│                      │  Pandas loop (this keeps memory use modest for the
│                      │  reduced, pre-filtered dataset).
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  7. Exact Haversine  │  Compute precise distance for each candidate
│     Distance         │  pair; retain rows with distance ≤ 0.15 nm
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  8. Collision Event  │  Order by distance; top-10 = collision candidate
│     Identification   │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  9. ±10 min          │  Filter full clean dataset for both MMSIs
│     Trajectories     │  within [t_collision − 10 min, + 10 min]
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  10. Output          │  TXT results, Cartopy map, SOG timeline
└──────────────────────┘
```

### Computational Efficiency

The naive approach to collision detection is an O(n²) Cartesian product of
every record with every other.  With ~1 million AIS pings per day and 31
days, this is computationally prohibitive.

We address this with three complementary strategies:

1. **Early spatial pre-filter** — a cheap bounding-box test drops ~95% of
   records before the expensive Haversine UDF is called.

2. **Time bucketing** — records are assigned to 1-minute integer buckets.
   The self-join condition `|bucket_A − bucket_B| ≤ 1` means we only
   compare pairs that are temporally proximate, reducing the search space
   by several orders of magnitude.

3. **PySpark broadcast joins** — small intermediate tables (e.g. the
   per-vessel mean SOG lookup) are broadcast to all executors, avoiding
   expensive shuffle operations.

### GPS Noise Handling

AIS receivers occasionally report erroneous positions.  We use two filters:

- **SOG spike filter**: any record with a speed-over-ground (SOG) field
  exceeding 30 knots is discarded.  This catches both outlier SOG values
  and the position fixes that accompany them.

- **Sequential jump filter**: for each vessel in chronological order, the
  implied speed between consecutive AIS points is computed.  If this
  exceeds 30 knots, the later point is discarded.  This prevents a GPS
  anomaly (e.g. a sudden 10 nm coordinate jump) from being incorrectly
  identified as a close approach.

### Stationary Vessel Filter

Vessels at anchor or in port transmit AIS at rest.  Two stationary vessels
berthed in the same harbour would trivially satisfy a distance criterion.
We exclude any vessel whose **mean SOG across the entire month** is below
**0.5 knots**.

Additionally, support/rescue vessels (those whose `Name` contains `RESCUE`)
are filtered out early in the pipeline to avoid false positives caused by
escort or response vessels following other ships.

---

## Configuration Parameters

All key thresholds are defined as constants at the top of
`src/collision_detector.py`:

| Constant | Default | Description |
|----------|---------|-------------|
| `CENTRE_LAT` / `CENTRE_LON` | 55.225 / 14.245 | AOI centre |
| `RADIUS_NM` | 50.0 | Analysis radius (nautical miles) |
| `COLLISION_THRESHOLD_NM` | 0.15 | Max separation to qualify as collision |
| `SOG_SPIKE_KNOTS` | 30.0 | SOG above this = noise |
| `MIN_SOG_MOVING` | 0.5 | Below this = stationary vessel |
| `TIME_BUCKET_MINUTES` | 2 | Temporal aggregation bucket width (minutes) |
| `PRE_COLLISION_WINDOW_MINUTES` | 10 | Window before approach to require movement |
| `POST_COLLISION_WINDOW_MINUTES` | 10 | Window after approach to detect stop/disappearance |

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DATA_DIR` | `/data` | Path to AIS CSV files inside container |
| `OUTPUT_DIR` | `/output` | Path for result files inside container |

---

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| PySpark | 3.5.0 | Distributed data processing |
| Pandas | 2.1.4 | Local trajectory manipulation |
| Matplotlib | 3.8.2 | Plotting |
| GeoPandas | latest | Geographic data handling and plotting |
| Contextily | latest | Tiled basemap fetching (OpenStreetMap) |
| NumPy | 1.26.3 | Numerical support |
| PyProj | 3.6.1 | Coordinate reprojection |
| Shapely | 2.0.2 | Geometric operations |

---

## Repository Structure

```
ais-collision/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── REPORT.md               # Written analysis and findings
├── data/                   # (not committed) — place AIS CSVs here
└── src/
    └── collision_detector.py   # Main PySpark application
```

---

## Notes

 - The visualisation uses GeoPandas + Contextily to render a geographic
   basemap behind the plotted trajectories. These Python packages (and
   their system dependencies such as GEOS/PROJ) are listed in
   `requirements.txt` and installed in the Docker image. If you run the
   script outside Docker without the required system libraries the
   basemap may not render, but the Spark processing will still complete.
- Spark logs are suppressed to WARN level to keep stdout readable.
