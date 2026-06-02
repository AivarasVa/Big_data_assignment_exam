import os
import sys
import math
import logging
from datetime import datetime, timedelta
from collections import namedtuple

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, DoubleType, LongType, IntegerType, TimestampType
)
from pyspark.sql.window import Window

import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
try:
    import geopandas as gpd
except ImportError:
    gpd = None
try:
    import contextily as ctx
except ImportError:
    ctx = None
from pyproj import Transformer

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
CENTRE_LAT             = 55.225000
CENTRE_LON             = 14.245000
RADIUS_NM              = 50.0
COLLISION_THRESHOLD_NM = 0.15
SOG_SPIKE_KNOTS        = 30.0
MIN_SOG_MOVING         = 0.5
PRE_COLLISION_WINDOW_MINUTES = 10
POST_COLLISION_WINDOW_MINUTES = 10
TIME_BUCKET_MINUTES    = 2
TOP_N_COLLISIONS       = 10

OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")
DATA_DIR   = os.environ.get("DATA_DIR",   "/data")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Haversine distance (nautical miles)
# ---------------------------------------------------------------------------
def haversine_nm(lat1, lon1, lat2, lon2):
    if any(v is None for v in (lat1, lon1, lat2, lon2)):
        return None
    R = 3440.065
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlam/2)**2
    return 2 * R * math.asin(math.sqrt(min(a, 1.0)))


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def build_spark():
    return (
        SparkSession.builder
        .appName("AIS-Collision-Detector")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.autoBroadcastJoinThreshold", "50mb")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Step 1 – Load & clean
# ---------------------------------------------------------------------------
def load_and_clean(spark):
    raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("encoding", "UTF-8")
        .csv(f"{DATA_DIR}/*.csv")
    )

    # Fix '# Timestamp' header
    raw = raw.toDF(*[c.replace("# ", "").strip() for c in raw.columns])

    df = (
        raw
        .withColumn("MMSI",      F.col("MMSI").cast(LongType()))
        .withColumn("Latitude",  F.col("Latitude").cast(DoubleType()))
        .withColumn("Longitude", F.col("Longitude").cast(DoubleType()))
        .withColumn("SOG",       F.col("SOG").cast(DoubleType()))
        .withColumn("COG",       F.col("COG").cast(DoubleType()))
        .withColumn("Heading",   F.col("Heading").cast(DoubleType()))
        .withColumn("ts", F.to_timestamp(F.col("Timestamp"), "dd/MM/yyyy HH:mm:ss"))
    )

    df = df.filter(
        (F.col("ts") >= F.lit("2021-12-01").cast(TimestampType())) &
        (F.col("ts") <  F.lit("2022-01-01").cast(TimestampType()))
    )
    df = df.dropna(subset=["MMSI", "ts", "Latitude", "Longitude"])
    df = df.filter(
        (F.col("Latitude")  >= -90)  & (F.col("Latitude")  <= 90) &
        (F.col("Longitude") >= -180) & (F.col("Longitude") <= 180)
    )
    df = df.filter(~F.upper(F.coalesce(F.col("Name"), F.lit(""))).contains("RESCUE"))

    return df


# ---------------------------------------------------------------------------
# Step 2 – GPS noise removal
# ---------------------------------------------------------------------------
def remove_gps_noise(df):

    df = df.filter(F.col("SOG").isNull() | (F.col("SOG") <= SOG_SPIKE_KNOTS))

    haversine_udf = F.udf(haversine_nm, DoubleType())
    w = Window.partitionBy("MMSI").orderBy("ts")

    df = (
        df
        .withColumn("prev_lat", F.lag("Latitude",  1).over(w))
        .withColumn("prev_lon", F.lag("Longitude", 1).over(w))
        .withColumn("prev_ts",  F.lag("ts",        1).over(w))
        .withColumn("elapsed_min",
            (F.unix_timestamp("ts") - F.unix_timestamp("prev_ts")) / 60.0)
        .withColumn("jump_nm",
            haversine_udf(F.col("prev_lat"), F.col("prev_lon"),
                          F.col("Latitude"), F.col("Longitude")))
        .withColumn("implied_sog",
            F.when(F.col("elapsed_min") > 0,
                   F.col("jump_nm") / (F.col("elapsed_min") / 60.0))
            .otherwise(None))
        .filter(F.col("implied_sog").isNull() |
                (F.col("implied_sog") <= SOG_SPIKE_KNOTS))
        .drop("prev_lat", "prev_lon", "prev_ts", "elapsed_min",
              "jump_nm", "implied_sog")
    )

    return df


# ---------------------------------------------------------------------------
# Step 3 – Spatial filter
# ---------------------------------------------------------------------------
def spatial_filter(spark, df):

    haversine_udf = F.udf(haversine_nm, DoubleType())
    lat_margin = RADIUS_NM / 60.0
    lon_margin = RADIUS_NM / (60.0 * math.cos(math.radians(CENTRE_LAT)))

    df = (
        df
        .filter(
            (F.col("Latitude")  >= CENTRE_LAT - lat_margin) &
            (F.col("Latitude")  <= CENTRE_LAT + lat_margin) &
            (F.col("Longitude") >= CENTRE_LON - lon_margin) &
            (F.col("Longitude") <= CENTRE_LON + lon_margin)
        )
        .withColumn("dist_from_centre_nm",
            haversine_udf(F.lit(CENTRE_LAT), F.lit(CENTRE_LON),
                          F.col("Latitude"), F.col("Longitude")))
        .filter(F.col("dist_from_centre_nm") <= RADIUS_NM)
    )

    return df


# ---------------------------------------------------------------------------
# Step 4 – Stationary vessel filter
# ---------------------------------------------------------------------------
def filter_stationary(df):

    vessel_sog = (
        df.groupBy("MMSI")
        .agg(F.mean("SOG").alias("mean_sog"))
        .filter(F.col("mean_sog") >= MIN_SOG_MOVING)
    )

    df_moving = df.join(
        F.broadcast(vessel_sog.select("MMSI")), on="MMSI", how="inner"
    )

    return df_moving


# ---------------------------------------------------------------------------
# Step 5 – Collision detection (aggregate → Pandas loop)
# ---------------------------------------------------------------------------
def detect_collisions(spark, df):

    # Aggregate to one position per vessel per 2-min bucket
    df_agg = (
        df
        .withColumn("bucket",
            (F.unix_timestamp("ts") / (TIME_BUCKET_MINUTES * 60))
            .cast(IntegerType()))
        .groupBy("MMSI", "bucket")
        .agg(
            F.mean("Latitude").alias("Latitude"),
            F.mean("Longitude").alias("Longitude"),
            F.mean("SOG").alias("SOG"),
            F.min("ts").alias("ts"),
            F.first("Name").alias("Name"),
        )
    )

    pdf = df_agg.toPandas()
    pdf["ts"] = pd.to_datetime(pdf["ts"])

    def vessel_stopped_after_collision(mmsi, t_collision):
        post_window_end = t_collision + timedelta(minutes=POST_COLLISION_WINDOW_MINUTES)
        post = pdf[
            (pdf["ts"] > t_collision) &
            (pdf["ts"] <= post_window_end) &
            (pdf["MMSI"] == mmsi)
        ]
        if post.empty:
            return True
        return bool(post["SOG"].fillna(0).le(MIN_SOG_MOVING).all())

    def vessel_moving_before_collision(mmsi, t_collision):
        pre_window_start = t_collision - timedelta(minutes=PRE_COLLISION_WINDOW_MINUTES)
        pre = pdf[
            (pdf["ts"] >= pre_window_start) &
            (pdf["ts"] < t_collision) &
            (pdf["MMSI"] == mmsi)
        ]
        if pre.empty:
            return False
        
        return bool(pre["SOG"].fillna(0).gt(MIN_SOG_MOVING).all())

    # Find top-N closest pairs across all buckets
    Row = namedtuple("Row", [
        "mmsi_a","mmsi_b","name_a","name_b",
        "ts_a","ts_b","lat_a","lon_a","lat_b","lon_b",
        "sog_a","sog_b","pair_dist_nm"
    ])

    candidates = []
    seen_pairs = set()

    buckets = sorted(pdf["bucket"].unique())
    for bucket in buckets:
        group = pdf[pdf["bucket"] == bucket].reset_index(drop=True)
        n = len(group)
        if n < 2:
            continue
        for i in range(n):
            for j in range(i + 1, n):
                mmsi_a = int(group.loc[i, "MMSI"])
                mmsi_b = int(group.loc[j, "MMSI"])
                if mmsi_a == mmsi_b:
                    continue
                pair_key = (min(mmsi_a, mmsi_b), max(mmsi_a, mmsi_b))

                dist = haversine_nm(
                    group.loc[i, "Latitude"], group.loc[i, "Longitude"],
                    group.loc[j, "Latitude"], group.loc[j, "Longitude"]
                )
                if dist is None or dist > COLLISION_THRESHOLD_NM:
                    continue

                t_a = pd.Timestamp(group.loc[i, "ts"]).to_pydatetime()
                t_b = pd.Timestamp(group.loc[j, "ts"]).to_pydatetime()
                t_collision = datetime.utcfromtimestamp(
                    (t_a.timestamp() + t_b.timestamp()) / 2.0
                )

                # Keep only encounters where both vessels are moving before
                # the close approach, and one vessel then stops or disappears
                # afterward.
                if not (
                    vessel_moving_before_collision(mmsi_a, t_collision) and
                    vessel_moving_before_collision(mmsi_b, t_collision) and
                    (
                        vessel_stopped_after_collision(mmsi_a, t_collision) or
                        vessel_stopped_after_collision(mmsi_b, t_collision)
                    )
                ):
                    continue

                # Keep only the closest encounter per unique vessel pair
                if pair_key in seen_pairs:
                    # Update if this is closer
                    for k, c in enumerate(candidates):
                        if (min(c.mmsi_a, c.mmsi_b), max(c.mmsi_a, c.mmsi_b)) == pair_key:
                            if dist < c.pair_dist_nm:
                                candidates[k] = Row(
                                    mmsi_a, mmsi_b,
                                    group.loc[i, "Name"], group.loc[j, "Name"],
                                    group.loc[i, "ts"],   group.loc[j, "ts"],
                                    group.loc[i, "Latitude"], group.loc[i, "Longitude"],
                                    group.loc[j, "Latitude"], group.loc[j, "Longitude"],
                                    group.loc[i, "SOG"],  group.loc[j, "SOG"],
                                    dist
                                )
                            break
                else:
                    seen_pairs.add(pair_key)
                    candidates.append(Row(
                        mmsi_a, mmsi_b,
                        group.loc[i, "Name"], group.loc[j, "Name"],
                        group.loc[i, "ts"],   group.loc[j, "ts"],
                        group.loc[i, "Latitude"], group.loc[i, "Longitude"],
                        group.loc[j, "Latitude"], group.loc[j, "Longitude"],
                        group.loc[i, "SOG"],  group.loc[j, "SOG"],
                        dist
                    ))

    if not candidates:
        log.warning("No collision candidates found within %.2f nm threshold.",
                    COLLISION_THRESHOLD_NM)
        return []

    # Sort by distance and return top N
    candidates.sort(key=lambda r: r.pair_dist_nm)
    top = candidates[:TOP_N_COLLISIONS]

    log.info("=" * 60)
    log.info("TOP %d COLLISION CANDIDATES", len(top))
    log.info("=" * 60)
    for idx, row in enumerate(top, 1):
        log.info("#%d  %s (%s)  vs  %s (%s)  —  %.1f m  @  %s",
                 idx,
                 row.name_a or "Unknown", row.mmsi_a,
                 row.name_b or "Unknown", row.mmsi_b,
                 row.pair_dist_nm * 1852,
                 row.ts_a)

    return top


# ---------------------------------------------------------------------------
# Step 6 – Extract ±10 min trajectories for one collision row
# ---------------------------------------------------------------------------
def extract_trajectories(spark, df_full, row):
    t_a = pd.Timestamp(row.ts_a).timestamp()
    t_b = pd.Timestamp(row.ts_b).timestamp()
    t_collision = datetime.utcfromtimestamp((t_a + t_b) / 2.0)

    t_start = t_collision - timedelta(minutes=10)
    t_end   = t_collision + timedelta(minutes=10)

    traj = (
        df_full
        .filter(
            F.col("MMSI").isin(int(row.mmsi_a), int(row.mmsi_b)) &
            (F.col("ts") >= F.lit(t_start).cast(TimestampType())) &
            (F.col("ts") <= F.lit(t_end).cast(TimestampType()))
        )
        .select("MMSI", "ts", "Latitude", "Longitude", "SOG")
        .orderBy("MMSI", "ts")
        .toPandas()
    )

    traj_a = traj[traj["MMSI"] == row.mmsi_a].copy()
    traj_b = traj[traj["MMSI"] == row.mmsi_b].copy()
    return traj_a, traj_b, t_collision


# ---------------------------------------------------------------------------
# Step 7 – Visualisation for one collision
# ---------------------------------------------------------------------------
def visualise(traj_a, traj_b, row, t_collision, index):
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    name_a = (row.name_a or str(row.mmsi_a)).strip()
    name_b = (row.name_b or str(row.mmsi_b)).strip()
    col_lat = (row.lat_a + row.lat_b) / 2
    col_lon = (row.lon_a + row.lon_b) / 2

    # ------------------------------------------------------------------
    # Map view + speed timeline
    # ------------------------------------------------------------------
    fig = plt.figure(figsize=(16, 6))
    gs = fig.add_gridspec(1, 2, width_ratios=[1.15, 1.0])
    ax_map = fig.add_subplot(gs[0, 0])
    ax_sog = fig.add_subplot(gs[0, 1])
    fig.suptitle(
        f"Collision #{index}: {name_a} (MMSI {row.mmsi_a})  vs  "
        f"{name_b} (MMSI {row.mmsi_b})\n"
        f"{t_collision.strftime('%d %b %Y %H:%M UTC')}  —  "
        f"separation {row.pair_dist_nm*1852:.0f} m",
        fontsize=12, fontweight="bold"
    )

    colors = {"a": "#e63946", "b": "#457b9d"}
    transformer = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)

    def to_mercator(lons, lats):
        x_vals, y_vals = transformer.transform(lons, lats)
        return x_vals, y_vals

    def load_world_map():
        try:
            return gpd.read_file(gpd.datasets.get_path("naturalearth_lowres"))
        except Exception:
            return None

    def plot_track(ax, traj, color, label):
        if traj.empty:
            ax.scatter([], [], label=f"{label} (no data)", color=color)
            return
        lons = traj["Longitude"].values
        lats = traj["Latitude"].values
        xs, ys = to_mercator(lons, lats)
        n = len(lons)
        for i in range(n - 1):
            alpha = 0.3 + 0.7 * (i / max(n - 1, 1))
            ax.plot([xs[i], xs[i+1]], [ys[i], ys[i+1]],
                    color=color, linewidth=2, alpha=alpha)
        ax.plot(xs[0],  ys[0],  "o", color=color, markersize=8,
                label=f"{label} start", zorder=5)
        ax.plot(xs[-1], ys[-1], "s", color=color, markersize=8,
                label=f"{label} end",   zorder=5)

    all_lons = list(traj_a["Longitude"].values) + list(traj_b["Longitude"].values)
    all_lats = list(traj_a["Latitude"].values) + list(traj_b["Latitude"].values)
    if all_lons and all_lats:
        pad_lon = max((max(all_lons) - min(all_lons)) * 0.25, 0.02)
        pad_lat = max((max(all_lats) - min(all_lats)) * 0.25, 0.02)
        x_min, x_max = min(all_lons) - pad_lon, max(all_lons) + pad_lon
        y_min, y_max = min(all_lats) - pad_lat, max(all_lats) + pad_lat
    else:
        x_min, x_max = col_lon - 0.05, col_lon + 0.05
        y_min, y_max = col_lat - 0.05, col_lat + 0.05

    min_x, min_y = transformer.transform(x_min, y_min)
    max_x, max_y = transformer.transform(x_max, y_max)

    ax_map.set_facecolor("#dcebf7")
    ax_map.set_xlim(min_x, max_x)
    ax_map.set_ylim(min_y, max_y)
    ax_map.grid(True, alpha=0.15, linewidth=0.5)

    if ctx is not None:
        try:
            ctx.add_basemap(
                ax_map,
                crs="EPSG:3857",
                source=ctx.providers.OpenStreetMap.Mapnik,
                zoom=14,
                attribution=False,
            )
        except Exception:
            world = load_world_map()
            if world is not None:
                world = world.to_crs(epsg=3857)
                world.plot(ax=ax_map, color="#f2efe9", edgecolor="#bdbdbd", linewidth=0.3, zorder=0)
    else:
        world = load_world_map()
        if world is not None:
            world = world.to_crs(epsg=3857)
            world.plot(ax=ax_map, color="#f2efe9", edgecolor="#bdbdbd", linewidth=0.3, zorder=0)

    plot_track(ax_map, traj_a, colors["a"], name_a)
    plot_track(ax_map, traj_b, colors["b"], name_b)

    col_x, col_y = transformer.transform(col_lon, col_lat)
    ax_map.plot(col_x, col_y, "*", color="gold", markersize=18,
                markeredgecolor="black", markeredgewidth=0.6,
                label="Collision point", zorder=7)

    ax_map.set_title("Trajectories on map (±10 min)")
    ax_map.legend(fontsize=8, loc="best")
    ax_map.set_xlabel("Web Mercator X")
    ax_map.set_ylabel("Web Mercator Y")
    ax_map.set_aspect("equal", adjustable="box")

    # ------------------------------------------------------------------
    # SOG timeline
    # ------------------------------------------------------------------
    for traj, color, label in [
        (traj_a, colors["a"], name_a),
        (traj_b, colors["b"], name_b)
    ]:
        if traj.empty:
            continue
        traj = traj.copy()
        traj["ts"] = pd.to_datetime(traj["ts"])
        ax_sog.plot(traj["ts"], traj["SOG"], color=color,
                    marker="o", markersize=4, linewidth=1.5, label=label)

    ax_sog.axvline(pd.Timestamp(t_collision), color="gold",
                   linewidth=2, linestyle="--", label="Collision time")
    ax_sog.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax_sog.set_xlabel("Time (UTC)")
    ax_sog.set_ylabel("SOG (knots)")
    ax_sog.set_title("Speed Over Ground")
    ax_sog.legend(fontsize=8)
    ax_sog.grid(True, alpha=0.3)

    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, f"collision_{index:02d}_"
                        f"{row.mmsi_a}_vs_{row.mmsi_b}.png")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    log.info("Plot saved → %s", path)


# ---------------------------------------------------------------------------
# Step 8 – Write results summary
# ---------------------------------------------------------------------------
def write_results(collisions, output_dir):
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, "collision_results.txt")
    lines = [
        "=" * 70,
        f"AIS COLLISION DETECTION — TOP {len(collisions)} RESULTS",
        "=" * 70, ""
    ]
    for idx, row in enumerate(collisions, 1):
        col_lat = (row.lat_a + row.lat_b) / 2
        col_lon = (row.lon_a + row.lon_b) / 2
        t_a = pd.Timestamp(row.ts_a).timestamp()
        t_b = pd.Timestamp(row.ts_b).timestamp()
        t_col = datetime.utcfromtimestamp((t_a + t_b) / 2.0)
        lines += [
            f"#{idx}  ──────────────────────────────────────────────────",
            f"  Vessel A  MMSI : {row.mmsi_a}   Name: {row.name_a}",
            f"  Vessel B  MMSI : {row.mmsi_b}   Name: {row.name_b}",
            f"  Timestamp      : {t_col.strftime('%Y-%m-%d %H:%M:%S UTC')}",
            f"  Position       : {col_lat:.6f}°N  {col_lon:.6f}°E",
            f"  Separation     : {row.pair_dist_nm:.4f} nm  "
            f"({row.pair_dist_nm*1852:.1f} m)",
            f"  SOG A / B      : {row.sog_a:.1f} kn / {row.sog_b:.1f} kn",
            ""
        ]
    lines.append("=" * 70)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = load_and_clean(spark)
    df = remove_gps_noise(df)
    df = spatial_filter(spark, df)
    df = filter_stationary(df)

    df_clean = df.persist()
    df_clean.count()

    collisions = detect_collisions(spark, df_clean)

    if not collisions:
        log.error("No collisions found.")
        spark.stop()
        sys.exit(1)

    write_results(collisions, OUTPUT_DIR)

    for idx, row in enumerate(collisions, 1):
        try:
            traj_a, traj_b, t_col = extract_trajectories(spark, df_clean, row)
            visualise(traj_a, traj_b, row, t_col, idx)
        except Exception as e:
            log.warning("Could not visualise collision #%d: %s", idx, e)

    df_clean.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()