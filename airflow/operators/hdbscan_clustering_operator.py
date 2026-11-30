import polars as pl
import pandas as pd
import logging
import json
import psycopg2
from psycopg2.extras import execute_values
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import DBSCAN
import hdbscan
from hdbscan.validity import validity_index
from datetime import datetime
from typing import Dict, Optional, List, Tuple

logger = logging.getLogger(__name__)

class HDBSCANEarthquakeClusterer:
    RISK_THRESHOLDS = {
        'LOW': {
            'description': 'Low seismic activity (M_eff < 4.5)',
            'score_max': 4.5
        },
        'MEDIUM': {
            'description': 'Moderate seismic activity (4.5 <= M_eff < 4.8)',
            'score_min': 4.5,
            'score_max': 4.8
        },
        'HIGH': {
            'description': 'High seismic activity (4.8 <= M_eff < 5.2)',
            'score_min': 4.8,
            'score_max': 5.2
        },
        'VERY_HIGH': {
            'description': 'Very high seismic activity (M_eff >= 5.2)',
            'score_min': 5.2
        }
    }

    DEPTH_ADJUSTMENT = {'shallow': 0.2, 'intermediate': 0.0, 'deep': -0.2}
    MAX_CLUSTER_ADJUSTMENT = 0.2

    RING_OF_FIRE_ZONES = [
        'Indonesia-Philippines Arc',
        'Philippines-Taiwan Arc',
        'Japan-Kuril Arc',
        'Java Trench',
        'Kamchatka-Aleutian Arc',
    ]

    def __init__(
        self,
        postgres_host: str = 'postgres',
        postgres_user: str = 'postgres',
        postgres_password: str = 'seismo123',
        postgres_db: str = 'seismo_sphere',
        dbscan_eps: float = 0.5,
        dbscan_min_samples: int = 5,
        hdbscan_min_cluster_size: Optional[int] = None,
        hdbscan_min_samples: Optional[int] = None,
        hdbscan_param_grid: Optional[Dict[str, List[int]]] = None,
        max_noise_ratio: float = 0.35,
        srid: int = 4326,
        batch_size: int = 1000
    ):
        self.postgres_config = {
            'host': postgres_host,
            'user': postgres_user,
            'password': postgres_password,
            'database': postgres_db,
            'port': 5432
        }
        
        self.dbscan_eps = dbscan_eps
        self.dbscan_min_samples = dbscan_min_samples
        self.hdbscan_min_cluster_size = hdbscan_min_cluster_size
        self.hdbscan_min_samples = hdbscan_min_samples
        self.hdbscan_param_grid = hdbscan_param_grid or {
            'min_cluster_size': [25, 30, 35, 40],
            'min_samples': [25, 30],
        }
        self.max_noise_ratio = max_noise_ratio
        self.srid = srid
        self.batch_size = batch_size
        self.feature_columns = ['latitude', 'longitude', 'magnitude', 'depth']

        self.raw_data = None
        self.features_df = None
        self.features_scaled = None        
        self.features_hypocenter = None    
        self.dbscan_labels = None
        self.hdbscan_labels = None
        self.hdbscan_probs = None
        self.border_labels = None
        self.hdbscan_dbcv = None
        self.hdbscan_tuning_results: List[Dict] = []
        self.scope_stats: Dict = {}
        self.scaler = None
        self.conn = None

        logger.info(f"Earthquake Clusterer initialized")
        logger.info(f"  PostgreSQL: {postgres_host}/{postgres_db}")
        logger.info(f"  DBSCAN: eps={dbscan_eps}, min_samples={dbscan_min_samples}")
        if hdbscan_min_cluster_size and hdbscan_min_samples:
            logger.info(f"  HDBSCAN: min_cluster_size={hdbscan_min_cluster_size}, min_samples={hdbscan_min_samples} (fixed)")
        else:
            logger.info(f"  HDBSCAN: auto-tuned over {self.hdbscan_param_grid}, max noise ratio={max_noise_ratio:.0%}")
        logger.info(f"  Batch size: {batch_size}")
    
    def connect_postgres(self) -> Optional[psycopg2.extensions.connection]:
        try:
            conn = psycopg2.connect(**self.postgres_config)
            logger.info(f"Connected to PostgreSQL: {self.postgres_config['host']}/{self.postgres_config['database']}")
            return conn
        except psycopg2.Error as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            return None
    
    def read_earthquake_data(self) -> Optional[pl.DataFrame]:
        conn = None
        try:
            conn = self.connect_postgres()
            if not conn:
                return None
            
            cur = conn.cursor()
            cur.execute("""
                SELECT seismic_zone,
                       COUNT(*) AS total,
                       COUNT(*) FILTER (
                           WHERE latitude IS NULL OR longitude IS NULL
                              OR magnitude IS NULL OR depth IS NULL
                       ) AS incomplete
                FROM earthquakes
                GROUP BY seismic_zone
                ORDER BY total DESC
            """)
            zone_rows = cur.fetchall()
            total_source = sum(r[1] for r in zone_rows)
            in_scope = {r[0]: r[1] - r[2] for r in zone_rows if r[0] in self.RING_OF_FIRE_ZONES}
            out_of_scope = {(r[0] or 'Unknown'): r[1] for r in zone_rows if r[0] not in self.RING_OF_FIRE_ZONES}
            incomplete_in_scope = sum(r[2] for r in zone_rows if r[0] in self.RING_OF_FIRE_ZONES)
            self.scope_stats = {
                'total_source_records': int(total_source),
                'excluded_out_of_scope': int(sum(out_of_scope.values())),
                'excluded_incomplete': int(incomplete_in_scope),
                'excluded_by_zone': {k: int(v) for k, v in out_of_scope.items()},
                'included_by_zone': {z: int(in_scope.get(z, 0)) for z in self.RING_OF_FIRE_ZONES},
            }

            logger.info(f"  Source table 'earthquakes': {total_source:,} records")
            logger.info(f"  Included (Ring of Fire zones):")
            for zone, count in self.scope_stats['included_by_zone'].items():
                logger.info(f"    + {zone:28s} {count:6,}")
            logger.info(f"  Excluded (outside Ring of Fire scope):")
            for zone, count in out_of_scope.items():
                logger.info(f"    - {zone:28s} {count:6,}")
            if incomplete_in_scope:
                logger.info(f"  Excluded (missing lat/lon/mag/depth): {incomplete_in_scope:,}")

            query = """
                SELECT
                    id,
                    datetime,
                    latitude,
                    longitude,
                    magnitude,
                    depth
                FROM earthquakes
                WHERE latitude IS NOT NULL
                  AND longitude IS NOT NULL
                  AND magnitude IS NOT NULL
                  AND depth IS NOT NULL
                  AND seismic_zone IN %s
                ORDER BY datetime DESC
            """

            logger.info(f"Reading earthquake data from PostgreSQL...")
            logger.info(f"  Restricted to Ring of Fire zones: {', '.join(self.RING_OF_FIRE_ZONES)}")
            cur.execute(query, (tuple(self.RING_OF_FIRE_ZONES),))
            
            columns = [desc[0] for desc in cur.description]
            rows = cur.fetchall()
            
            if not rows:
                logger.warning(f"No data found in earthquakes table")
                return None
            
            data_dict = {col: [] for col in columns}
            for row in rows:
                for col, val in zip(columns, row):
                    data_dict[col].append(val)
            
            df = pl.DataFrame(data_dict)
            logger.info(f"Loaded {len(df):,} earthquake records from PostgreSQL")
            
            cur.close()
            
            return df
        
        except Exception as e:
            logger.error(f"Error reading earthquake data: {e}")
            return None
        
        finally:
            if conn:
                conn.close()
    
    @staticmethod
    def to_hypocenter_km(latitude: np.ndarray, longitude: np.ndarray, depth: np.ndarray) -> np.ndarray:
        lat = np.radians(latitude)
        lon = np.radians(longitude)
        radius = 6371.0 - depth
        return np.column_stack([
            radius * np.cos(lat) * np.cos(lon),
            radius * np.cos(lat) * np.sin(lon),
            radius * np.sin(lat),
        ]).astype(np.float64)

    def prepare_features(self) -> bool:
        try:
            logger.info(f"Preparing features for clustering...")
            
            if self.raw_data is None or len(self.raw_data) == 0:
                logger.error(f"No data available for feature preparation")
                return False
            
            self.features_df = self.raw_data.select(self.feature_columns)
            
            features_array = self.features_df.to_numpy()
            
            features_array = np.nan_to_num(features_array, nan=0.0, posinf=0.0, neginf=0.0)
            
            logger.info(f"Features shape: {features_array.shape}")
            logger.info(f"  - Latitude range: [{features_array[:, 0].min():.2f}, {features_array[:, 0].max():.2f}]")
            logger.info(f"  - Longitude range: [{features_array[:, 1].min():.2f}, {features_array[:, 1].max():.2f}]")
            logger.info(f"  - Magnitude range: [{features_array[:, 2].min():.2f}, {features_array[:, 2].max():.2f}]")
            logger.info(f"  - Depth range: [{features_array[:, 3].min():.2f}, {features_array[:, 3].max():.2f}]")
            
            self.scaler = StandardScaler()
            self.features_scaled = self.scaler.fit_transform(features_array)
            
            logger.info(f"Features scaled using StandardScaler (used by DBSCAN)")
            logger.info(f"  - Mean: [{self.features_scaled.mean(axis=0)}]")
            logger.info(f"  - Std: [{self.features_scaled.std(axis=0)}]")

            self.features_hypocenter = self.to_hypocenter_km(
                features_array[:, 0], features_array[:, 1], features_array[:, 3]
            )
            logger.info(f"Hypocenter features (x, y, z in km) prepared for HDBSCAN")

            return True
        
        except Exception as e:
            logger.error(f"Error preparing features: {e}")
            return False
    
    def run_dbscan(self) -> bool:
        try:
            logger.info(f"Running DBSCAN clustering...")
            logger.info(f"  Parameters: eps={self.dbscan_eps}, min_samples={self.dbscan_min_samples}")
            
            if self.features_scaled is None:
                logger.error(f"Features not prepared yet")
                return False
            
            dbscan = DBSCAN(eps=self.dbscan_eps, min_samples=self.dbscan_min_samples)
            self.dbscan_labels = dbscan.fit_predict(self.features_scaled)
            
            n_clusters = len(set(self.dbscan_labels)) - (1 if -1 in self.dbscan_labels else 0)
            n_noise = list(self.dbscan_labels).count(-1)
            
            logger.info(f"DBSCAN Results:")
            logger.info(f"  - Number of clusters: {n_clusters}")
            logger.info(f"  - Number of noise points: {n_noise}")
            logger.info(f"  - Cluster distribution:")
            
            for cluster_id in sorted(set(self.dbscan_labels)):
                count = list(self.dbscan_labels).count(cluster_id)
                if cluster_id == -1:
                    logger.info(f"    - Noise: {count} points")
                else:
                    logger.info(f"    - Cluster {cluster_id}: {count} points")
            
            return True
        
        except Exception as e:
            logger.error(f"Error running DBSCAN: {e}")
            return False
    
    def _fit_hdbscan(self, min_cluster_size: int, min_samples: int) -> Tuple[hdbscan.HDBSCAN, Dict]:
        clusterer = hdbscan.HDBSCAN(
            min_cluster_size=min_cluster_size,
            min_samples=min_samples,
            cluster_selection_method='eom',
        )
        labels = clusterer.fit_predict(self.features_hypocenter)
        n_clusters = int(labels.max() + 1)
        noise_ratio = float(np.mean(labels == -1))
        dbcv = (
            float(validity_index(self.features_hypocenter, labels, metric='euclidean'))
            if n_clusters >= 2 else float('nan')
        )
        stats = {
            'min_cluster_size': int(min_cluster_size),
            'min_samples': int(min_samples),
            'n_clusters': n_clusters,
            'noise_ratio': noise_ratio,
            'dbcv': dbcv,
        }
        return clusterer, stats

    def _tune_hdbscan(self) -> Tuple[hdbscan.HDBSCAN, Dict]:
        best = None
        self.hdbscan_tuning_results = []
        for mcs in self.hdbscan_param_grid['min_cluster_size']:
            for ms in self.hdbscan_param_grid['min_samples']:
                clusterer, stats = self._fit_hdbscan(mcs, ms)
                stats['eligible'] = bool(
                    stats['n_clusters'] >= 2
                    and not np.isnan(stats['dbcv'])
                    and stats['noise_ratio'] <= self.max_noise_ratio
                )
                self.hdbscan_tuning_results.append(stats)
                logger.info(
                    f"  [tune] mcs={mcs:3d} ms={ms:3d} -> clusters={stats['n_clusters']:3d} "
                    f"noise={stats['noise_ratio']:6.1%} DBCV={stats['dbcv']:.4f}"
                    f"{'' if stats['eligible'] else '  (rejected)'}"
                )
                if stats['eligible'] and (best is None or stats['dbcv'] > best[1]['dbcv']):
                    best = (clusterer, stats)

        if best is None:
            logger.warning(
                f"No candidate met noise ratio <= {self.max_noise_ratio:.0%}; "
                f"falling back to the lowest-noise candidate"
            )
            fallback = min(self.hdbscan_tuning_results, key=lambda s: s['noise_ratio'])
            best = self._fit_hdbscan(fallback['min_cluster_size'], fallback['min_samples'])
        return best

    def _assign_border_points(self, labels: np.ndarray, min_samples: int) -> np.ndarray:
        from sklearn.neighbors import NearestNeighbors

        border = labels.copy()
        clustered = np.where(labels >= 0)[0]
        noise = np.where(labels == -1)[0]
        if len(clustered) == 0 or len(noise) == 0:
            return border

        core_dist = (
            NearestNeighbors(n_neighbors=min_samples)
            .fit(self.features_hypocenter)
            .kneighbors(self.features_hypocenter[clustered])[0][:, -1]
        )
        dist, idx = (
            NearestNeighbors(n_neighbors=1)
            .fit(self.features_hypocenter[clustered])
            .kneighbors(self.features_hypocenter[noise])
        )
        reachable = dist[:, 0] <= core_dist[idx[:, 0]]
        border[noise[reachable]] = labels[clustered[idx[reachable, 0]]]
        return border

    def run_hdbscan(self) -> bool:
        try:
            logger.info(f"Running HDBSCAN clustering on 3D hypocenter coordinates (km)...")

            if self.features_hypocenter is None:
                logger.error(f"Features not prepared yet")
                return False

            if self.hdbscan_min_cluster_size and self.hdbscan_min_samples:
                clusterer, stats = self._fit_hdbscan(self.hdbscan_min_cluster_size, self.hdbscan_min_samples)
            else:
                logger.info(f"  Tuning parameters (objective: max DBCV, noise <= {self.max_noise_ratio:.0%})")
                clusterer, stats = self._tune_hdbscan()

            self.hdbscan_min_cluster_size = stats['min_cluster_size']
            self.hdbscan_min_samples = stats['min_samples']
            self.hdbscan_labels = clusterer.labels_
            self.hdbscan_probs = clusterer.probabilities_
            self.hdbscan_dbcv = stats['dbcv']
            self.border_labels = self._assign_border_points(self.hdbscan_labels, self.hdbscan_min_samples)

            labels = self.hdbscan_labels
            n_clusters = int(labels.max() + 1)
            n_noise = int(np.sum(labels == -1))
            n_border = int(np.sum((labels == -1) & (self.border_labels >= 0)))
            sizes = np.bincount(labels[labels >= 0]) if n_clusters else np.array([0])

            logger.info(f"HDBSCAN Results:")
            logger.info(f"  - Selected: min_cluster_size={self.hdbscan_min_cluster_size}, min_samples={self.hdbscan_min_samples}")
            logger.info(f"  - Number of clusters: {n_clusters}")
            logger.info(f"  - Cluster size: min={sizes.min()}, median={int(np.median(sizes))}, max={sizes.max()}")
            logger.info(f"  - Number of noise points: {n_noise} ({n_noise / len(labels):.1%})")
            logger.info(f"  - Noise points reachable from a cluster (border): {n_border}")
            logger.info(f"  - Remaining isolated noise after border assignment: {n_noise - n_border} "
                        f"({(n_noise - n_border) / len(labels):.1%})")

            return True

        except Exception as e:
            logger.error(f"Error running HDBSCAN: {e}")
            return False

    def compute_clustering_quality(self) -> Optional[Dict]:
        try:
            logger.info("Computing clustering quality (DBCV)...")

            if self.features_hypocenter is None or self.hdbscan_labels is None:
                logger.error("Features or HDBSCAN labels not available")
                return None

            labels = np.asarray(self.hdbscan_labels)
            n_clusters = len(set(labels)) - (1 if -1 in labels else 0)
            n_noise = int(np.sum(labels == -1))
            total_records = int(len(labels))

            if n_clusters < 2:
                logger.warning("Not enough clusters to compute a meaningful DBCV score")
                return None

            score = self.hdbscan_dbcv
            if score is None or np.isnan(score):
                score = float(validity_index(self.features_hypocenter, labels, metric='euclidean'))

            n_border = int(np.sum((labels == -1) & (self.border_labels >= 0))) if self.border_labels is not None else 0

            logger.info(
                f"✓ DBCV score: {score:.4f} "
                f"({n_clusters} clusters, {n_noise} noise points, {total_records} total)"
            )

            return {
                'dbcv_score': float(score),
                'n_clusters': n_clusters,
                'n_noise': n_noise,
                'total_records': total_records,
                'n_border_assigned': n_border,
                'min_cluster_size': int(self.hdbscan_min_cluster_size),
                'min_samples': int(self.hdbscan_min_samples),
                'feature_space': 'hypocenter_xyz_km',
                'total_source_records': self.scope_stats.get('total_source_records'),
                'excluded_out_of_scope': self.scope_stats.get('excluded_out_of_scope'),
                'excluded_by_zone': self.scope_stats.get('excluded_by_zone', {}),
            }

        except Exception as e:
            logger.error(f"Error computing clustering quality: {e}")
            return None

    def save_clustering_quality_to_postgres(self, quality: Dict) -> bool:
        conn = None
        cursor = None
        try:
            conn = self.connect_postgres()
            if not conn:
                logger.error("Failed to connect to PostgreSQL for clustering quality")
                return False

            cursor = conn.cursor()

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS clustering_quality_summary (
                    id SERIAL PRIMARY KEY,
                    algorithm VARCHAR(20) NOT NULL UNIQUE,
                    dbcv_score FLOAT NOT NULL,
                    n_clusters INTEGER NOT NULL,
                    n_noise INTEGER NOT NULL,
                    total_records INTEGER NOT NULL,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cursor.execute("""
                ALTER TABLE clustering_quality_summary
                    ADD COLUMN IF NOT EXISTS n_border_assigned INTEGER,
                    ADD COLUMN IF NOT EXISTS min_cluster_size INTEGER,
                    ADD COLUMN IF NOT EXISTS min_samples INTEGER,
                    ADD COLUMN IF NOT EXISTS feature_space VARCHAR(50),
                    ADD COLUMN IF NOT EXISTS total_source_records INTEGER,
                    ADD COLUMN IF NOT EXISTS excluded_out_of_scope INTEGER,
                    ADD COLUMN IF NOT EXISTS excluded_by_zone JSONB
            """)

            cursor.execute(
                """
                INSERT INTO clustering_quality_summary
                    (algorithm, dbcv_score, n_clusters, n_noise, total_records,
                     n_border_assigned, min_cluster_size, min_samples, feature_space,
                     total_source_records, excluded_out_of_scope, excluded_by_zone)
                VALUES ('hdbscan', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (algorithm) DO UPDATE SET
                    dbcv_score = EXCLUDED.dbcv_score,
                    n_clusters = EXCLUDED.n_clusters,
                    n_noise = EXCLUDED.n_noise,
                    total_records = EXCLUDED.total_records,
                    n_border_assigned = EXCLUDED.n_border_assigned,
                    min_cluster_size = EXCLUDED.min_cluster_size,
                    min_samples = EXCLUDED.min_samples,
                    feature_space = EXCLUDED.feature_space,
                    total_source_records = EXCLUDED.total_source_records,
                    excluded_out_of_scope = EXCLUDED.excluded_out_of_scope,
                    excluded_by_zone = EXCLUDED.excluded_by_zone,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    quality['dbcv_score'], quality['n_clusters'], quality['n_noise'], quality['total_records'],
                    quality.get('n_border_assigned'), quality.get('min_cluster_size'), quality.get('min_samples'),
                    quality.get('feature_space'), quality.get('total_source_records'),
                    quality.get('excluded_out_of_scope'), json.dumps(quality.get('excluded_by_zone', {})),
                ),
            )

            conn.commit()
            logger.info("✓ Clustering quality summary saved to PostgreSQL")
            return True

        except Exception as e:
            logger.error(f"Error saving clustering quality summary: {e}")
            if conn:
                conn.rollback()
            return False

        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()

    def create_cluster_tables(self) -> bool:
        conn = None
        try:
            conn = self.connect_postgres()
            if not conn:
                return False
            
            cur = conn.cursor()
            
            create_dbscan_table = f"""
                DROP TABLE IF EXISTS earthquakes_dbscan_clusters CASCADE;
                
                CREATE TABLE earthquakes_dbscan_clusters (
                    id TEXT PRIMARY KEY,
                    datetime TIMESTAMP,
                    latitude FLOAT8,
                    longitude FLOAT8,
                    magnitude FLOAT8,
                    depth FLOAT8,
                    cluster_id INT,
                    geometry geometry(POINT, {self.srid}),
                    clustering_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX idx_dbscan_cluster_id ON earthquakes_dbscan_clusters(cluster_id);
                CREATE INDEX idx_dbscan_geometry ON earthquakes_dbscan_clusters USING GIST(geometry);
            """
            
            create_hdbscan_table = f"""
                DROP TABLE IF EXISTS earthquakes_hdbscan_clusters CASCADE;
                
                CREATE TABLE earthquakes_hdbscan_clusters (
                    id TEXT PRIMARY KEY,
                    datetime TIMESTAMP,
                    latitude FLOAT8,
                    longitude FLOAT8,
                    magnitude FLOAT8,
                    depth FLOAT8,
                    cluster_id INT,
                    border_cluster_id INT,
                    hdbscan_probability FLOAT8,
                    geometry geometry(POINT, {self.srid}),
                    clustering_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX idx_hdbscan_cluster_id ON earthquakes_hdbscan_clusters(cluster_id);
                CREATE INDEX idx_hdbscan_geometry ON earthquakes_hdbscan_clusters USING GIST(geometry);
            """
            
            logger.info(f"Creating DBSCAN clustering table...")
            cur.execute(create_dbscan_table)
            logger.info(f"Created earthquakes_dbscan_clusters table")
            
            logger.info(f"Creating HDBSCAN clustering table...")
            cur.execute(create_hdbscan_table)
            logger.info(f"Created earthquakes_hdbscan_clusters table")
            
            conn.commit()
            cur.close()
            
            return True
        
        except Exception as e:
            logger.error(f"Error creating cluster tables: {e}")
            if conn:
                conn.rollback()
            return False
        
        finally:
            if conn:
                conn.close()
    
    def save_dbscan_clusters(self) -> bool:
        conn = None
        try:
            if self.raw_data is None or self.dbscan_labels is None:
                logger.error(f"Data or DBSCAN labels not available")
                return False
            
            conn = self.connect_postgres()
            if not conn:
                return False
            
            cur = conn.cursor()
            
            logger.info(f"Saving DBSCAN cluster results to PostgreSQL...")
            
            raw_data_dicts = self.raw_data.to_dicts()
            
            data_to_insert = []
            for idx, row_dict in enumerate(raw_data_dicts):
                cluster_id = int(self.dbscan_labels[idx])
                
                earthquake_id = str(row_dict['id'])
                datetime_val = row_dict['datetime']
                latitude = float(row_dict['latitude'])
                longitude = float(row_dict['longitude'])
                magnitude = float(row_dict['magnitude'])
                depth = float(row_dict['depth'])
                
                latitude = 0.0 if np.isnan(latitude) else latitude
                longitude = 0.0 if np.isnan(longitude) else longitude
                magnitude = 0.0 if np.isnan(magnitude) else magnitude
                depth = 0.0 if np.isnan(depth) else depth
                
                geometry_wkt = f"SRID={self.srid};POINT({longitude} {latitude})"
                
                data_to_insert.append((
                    earthquake_id,
                    datetime_val,
                    latitude,
                    longitude,
                    magnitude,
                    depth,
                    cluster_id,
                    geometry_wkt
                ))
            
            insert_query = """
                INSERT INTO earthquakes_dbscan_clusters 
                (id, datetime, latitude, longitude, magnitude, depth, cluster_id, geometry)
                VALUES %s
                ON CONFLICT (id) DO NOTHING
            """
            
            for i in range(0, len(data_to_insert), self.batch_size):
                batch = data_to_insert[i:i + self.batch_size]
                
                try:
                    execute_values(cur, insert_query, batch, page_size=self.batch_size)
                    conn.commit()
                    logger.info(f"  - Inserted batch {i//self.batch_size + 1} ({len(batch)} records)")
                
                except Exception as e:
                    logger.error(f"  - Error inserting batch: {e}")
                    conn.rollback()
                    raise
            
            logger.info(f"Successfully saved {len(data_to_insert):,} DBSCAN cluster results")
            cur.close()
            
            return True
        
        except Exception as e:
            logger.error(f"Error saving DBSCAN clusters: {e}")
            if conn:
                conn.rollback()
            return False
        
        finally:
            if conn:
                conn.close()
    
    def save_hdbscan_clusters(self) -> bool:
        conn = None
        try:
            if self.raw_data is None or self.hdbscan_labels is None:
                logger.error(f"Data or HDBSCAN labels not available")
                return False
            
            conn = self.connect_postgres()
            if not conn:
                return False
            
            cur = conn.cursor()
            
            logger.info(f"Saving HDBSCAN cluster results to PostgreSQL...")
            
            raw_data_dicts = self.raw_data.to_dicts()
            
            data_to_insert = []
            for idx, row_dict in enumerate(raw_data_dicts):
                cluster_id = int(self.hdbscan_labels[idx])
                border_cluster_id = int(self.border_labels[idx])
                probability = float(self.hdbscan_probs[idx])
                
                earthquake_id = str(row_dict['id'])
                datetime_val = row_dict['datetime']
                latitude = float(row_dict['latitude'])
                longitude = float(row_dict['longitude'])
                magnitude = float(row_dict['magnitude'])
                depth = float(row_dict['depth'])
                
                latitude = 0.0 if np.isnan(latitude) else latitude
                longitude = 0.0 if np.isnan(longitude) else longitude
                magnitude = 0.0 if np.isnan(magnitude) else magnitude
                depth = 0.0 if np.isnan(depth) else depth
                
                geometry_wkt = f"SRID={self.srid};POINT({longitude} {latitude})"
                
                data_to_insert.append((
                    earthquake_id,
                    datetime_val,
                    latitude,
                    longitude,
                    magnitude,
                    depth,
                    cluster_id,
                    border_cluster_id,
                    probability,
                    geometry_wkt
                ))

            insert_query = """
                INSERT INTO earthquakes_hdbscan_clusters
                (id, datetime, latitude, longitude, magnitude, depth, cluster_id, border_cluster_id, hdbscan_probability, geometry)
                VALUES %s
                ON CONFLICT (id) DO NOTHING
            """
            
            for i in range(0, len(data_to_insert), self.batch_size):
                batch = data_to_insert[i:i + self.batch_size]
                
                try:
                    execute_values(cur, insert_query, batch, page_size=self.batch_size)
                    conn.commit()
                    logger.info(f"  - Inserted batch {i//self.batch_size + 1} ({len(batch)} records)")
                
                except Exception as e:
                    logger.error(f"  - Error inserting batch: {e}")
                    conn.rollback()
                    raise
            
            logger.info(f"Successfully saved {len(data_to_insert):,} HDBSCAN cluster results")
            cur.close()
            
            return True
        
        except Exception as e:
            logger.error(f"Error saving HDBSCAN clusters: {e}")
            if conn:
                conn.rollback()
            return False
        
        finally:
            if conn:
                conn.close()
    
    def get_summary_statistics(self) -> Dict:
        try:
            summary = {
                'total_records': len(self.raw_data) if (self.raw_data is not None and not self.raw_data.is_empty()) else 0,
                'timestamp': datetime.now().isoformat(),
                'dbscan': {
                    'n_clusters': 0,
                    'n_noise': 0,
                    'cluster_sizes': {}
                },
                'hdbscan': {
                    'n_clusters': 0,
                    'n_noise': 0,
                    'cluster_sizes': {}
                }
            }
            
            if self.dbscan_labels is not None:
                dbscan_n_clusters = len(set(self.dbscan_labels)) - (1 if -1 in self.dbscan_labels else 0)
                dbscan_n_noise = list(self.dbscan_labels).count(-1)
                
                summary['dbscan']['n_clusters'] = int(dbscan_n_clusters)
                summary['dbscan']['n_noise'] = int(dbscan_n_noise)
                
                for cluster_id in sorted(set(self.dbscan_labels)):
                    count = list(self.dbscan_labels).count(cluster_id)
                    summary['dbscan']['cluster_sizes'][int(cluster_id)] = int(count)
            
            if self.hdbscan_labels is not None:
                hdbscan_n_clusters = len(set(self.hdbscan_labels)) - (1 if -1 in self.hdbscan_labels else 0)
                hdbscan_n_noise = list(self.hdbscan_labels).count(-1)
                
                summary['hdbscan']['n_clusters'] = int(hdbscan_n_clusters)
                summary['hdbscan']['n_noise'] = int(hdbscan_n_noise)
                
                for cluster_id in sorted(set(self.hdbscan_labels)):
                    count = list(self.hdbscan_labels).count(cluster_id)
                    summary['hdbscan']['cluster_sizes'][int(cluster_id)] = int(count)
            
            return summary
        
        except Exception as e:
            logger.error(f"Error generating summary statistics: {e}")
            return {}
    
    def effective_magnitude(self, magnitude: float, depth: float, cluster_activity: float) -> float:
        if depth < 60:
            depth_adj = self.DEPTH_ADJUSTMENT['shallow']
        elif depth <= 300:
            depth_adj = self.DEPTH_ADJUSTMENT['intermediate']
        else:
            depth_adj = self.DEPTH_ADJUSTMENT['deep']
        return magnitude + depth_adj + self.MAX_CLUSTER_ADJUSTMENT * cluster_activity

    def assign_risk_level(self, magnitude: float, depth: float, cluster_activity: float) -> str:
        risk_score = self.effective_magnitude(magnitude, depth, cluster_activity)

        if risk_score >= self.RISK_THRESHOLDS['VERY_HIGH']['score_min']:
            return 'VERY_HIGH'
        elif risk_score >= self.RISK_THRESHOLDS['HIGH']['score_min']:
            return 'HIGH'
        elif risk_score >= self.RISK_THRESHOLDS['MEDIUM']['score_min']:
            return 'MEDIUM'
        else:
            return 'LOW'
    
    def update_risk_labels(self) -> bool:
        conn = None
        cursor = None
        try:
            conn = self.connect_postgres()
            if not conn:
                logger.error("Failed to connect to PostgreSQL for risk labeling")
                return False
            
            cursor = conn.cursor()
            
            cursor.execute("""
                SELECT column_name FROM information_schema.columns 
                WHERE table_name='earthquakes_hdbscan_clusters' AND column_name='risk_label'
            """)
            
            if not cursor.fetchone():
                logger.info("Adding risk_label column to earthquakes_hdbscan_clusters...")
                cursor.execute("""
                    ALTER TABLE earthquakes_hdbscan_clusters
                    ADD COLUMN risk_label VARCHAR(20) DEFAULT 'MEDIUM'
                """)
                conn.commit()
                logger.info("✓ Column risk_label added")
            
            cursor.execute("""
                SELECT id, magnitude, depth, cluster_id,
                       COALESCE(border_cluster_id, cluster_id) AS activity_cluster_id
                FROM earthquakes_hdbscan_clusters
                ORDER BY cluster_id
            """)
            rows = cursor.fetchall()

            if not rows:
                logger.warning("No HDBSCAN clusters to assign risk labels")
                return False

            from collections import Counter
            cluster_sizes = Counter(row[4] for row in rows if row[4] is not None and row[4] >= 0)
            if cluster_sizes:
                log_min = np.log10(min(cluster_sizes.values()))
                log_max = np.log10(max(cluster_sizes.values()))
            else:
                log_min = log_max = 0.0

            def cluster_activity(activity_cluster_id) -> float:
                if activity_cluster_id is None or activity_cluster_id < 0:
                    return 0.0
                if log_max == log_min:
                    return 1.0
                return float((np.log10(cluster_sizes[activity_cluster_id]) - log_min) / (log_max - log_min))

            risk_labels = []
            risk_labels_with_cluster = []
            for row in rows:
                earthquake_id = row[0]
                magnitude = row[1]
                depth = row[2]
                cluster_id = row[3]

                risk_label = self.assign_risk_level(magnitude, depth, cluster_activity(row[4]))
                risk_labels.append((risk_label, earthquake_id))
                risk_labels_with_cluster.append((risk_label, cluster_id))

            logger.info(f"Updating {len(risk_labels)} records with risk labels...")
            cursor.executemany(
                """
                    UPDATE earthquakes_hdbscan_clusters
                    SET risk_label = %s
                    WHERE id = %s
                """,
                risk_labels
            )
            conn.commit()

            logger.info(f"✓ Updated {len(risk_labels)} earthquake records with risk labels")

            with_noise_labels = [label for label, _ in risk_labels_with_cluster]
            without_noise_labels = [label for label, cluster_id in risk_labels_with_cluster if cluster_id != -1]

            risk_dist_with_noise = self._build_risk_distribution(with_noise_labels)
            risk_dist_without_noise = self._build_risk_distribution(without_noise_labels)

            logger.info("\nRISK LEVEL DISTRIBUTION (WITH NOISE):")
            for risk_level in ['VERY_HIGH', 'HIGH', 'MEDIUM', 'LOW']:
                stats = risk_dist_with_noise[risk_level]
                logger.info(f"  {risk_level:12s}: {stats['count']:6d} earthquakes ({stats['percentage']:5.1f}%)")

            logger.info("\nRISK LEVEL DISTRIBUTION (WITHOUT NOISE):")
            for risk_level in ['VERY_HIGH', 'HIGH', 'MEDIUM', 'LOW']:
                stats = risk_dist_without_noise[risk_level]
                logger.info(f"  {risk_level:12s}: {stats['count']:6d} earthquakes ({stats['percentage']:5.1f}%)")

            self.save_risk_distribution_to_postgres(
                cursor,
                conn,
                scope='with_noise',
                total_records=len(with_noise_labels),
                distribution=risk_dist_with_noise,
            )
            self.save_risk_distribution_to_postgres(
                cursor,
                conn,
                scope='without_noise',
                total_records=len(without_noise_labels),
                distribution=risk_dist_without_noise,
            )

            return True
            
        except Exception as e:
            logger.error(f"Error updating risk labels: {e}")
            import traceback
            traceback.print_exc()
            if conn:
                conn.rollback()
            return False
        
        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()

    @staticmethod
    def _build_risk_distribution(labels: List[str]) -> Dict[str, Dict[str, float]]:
        from collections import Counter

        counts = Counter(labels)
        total = len(labels)

        distribution = {}
        for risk_level in ['VERY_HIGH', 'HIGH', 'MEDIUM', 'LOW']:
            count = counts.get(risk_level, 0)
            percentage = (count / total) * 100 if total else 0
            distribution[risk_level] = {'count': count, 'percentage': round(percentage, 2)}

        return distribution

    def save_risk_distribution_to_postgres(
        self,
        cursor,
        conn,
        scope: str,
        total_records: int,
        distribution: Dict[str, Dict[str, float]],
    ) -> bool:
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS risk_distribution_summary (
                    id SERIAL PRIMARY KEY,
                    scope VARCHAR(20) NOT NULL UNIQUE,
                    total_records INTEGER NOT NULL,
                    distribution JSONB NOT NULL,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            cursor.execute(
                """
                INSERT INTO risk_distribution_summary (scope, total_records, distribution)
                VALUES (%s, %s, %s::jsonb)
                ON CONFLICT (scope) DO UPDATE SET
                    total_records = EXCLUDED.total_records,
                    distribution = EXCLUDED.distribution,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (scope, total_records, json.dumps(distribution)),
            )
            conn.commit()

            logger.info(f"✓ Risk distribution summary saved ({scope})")
            return True

        except Exception as e:
            logger.error(f"Error saving risk distribution summary ({scope}): {e}")
            conn.rollback()
            return False

    def run_full_pipeline(self) -> Dict:
        logger.info(f"="*70)
        logger.info(f"EARTHQUAKE CLUSTERING PIPELINE")
        logger.info(f"="*70)
        
        try:
            logger.info(f"\nStep 1: Reading earthquake data from PostgreSQL...")
            self.raw_data = self.read_earthquake_data()
            if self.raw_data is None or len(self.raw_data) == 0:
                logger.error(f"Failed to read earthquake data")
                return {'status': 'FAILED', 'error': 'No earthquake data available'}
            
            logger.info(f"\nStep 2: Preparing features...")
            if not self.prepare_features():
                return {'status': 'FAILED', 'error': 'Feature preparation failed'}
            
            logger.info(f"\nStep 3: Creating cluster tables...")
            if not self.create_cluster_tables():
                return {'status': 'FAILED', 'error': 'Table creation failed'}
            
            logger.info(f"\nStep 4: Running DBSCAN clustering...")
            if not self.run_dbscan():
                return {'status': 'FAILED', 'error': 'DBSCAN clustering failed'}
            
            logger.info(f"\nStep 5: Saving DBSCAN results...")
            if not self.save_dbscan_clusters():
                return {'status': 'FAILED', 'error': 'DBSCAN save failed'}
            
            logger.info(f"\nStep 6: Running HDBSCAN clustering...")
            if not self.run_hdbscan():
                return {'status': 'FAILED', 'error': 'HDBSCAN clustering failed'}
            
            logger.info(f"\nStep 7: Saving HDBSCAN results...")
            if not self.save_hdbscan_clusters():
                return {'status': 'FAILED', 'error': 'HDBSCAN save failed'}
            
            logger.info(f"\nStep 8: Computing clustering quality (DBCV)...")
            quality = self.compute_clustering_quality()
            if quality:
                self.save_clustering_quality_to_postgres(quality)
            else:
                logger.warning("Clustering quality computation failed, continuing...")

            logger.info(f"\nStep 9: Assigning risk labels to earthquakes...")
            if not self.update_risk_labels():
                logger.warning("Risk label assignment failed, continuing...")

            logger.info(f"\nStep 10: Generating summary statistics...")
            summary = self.get_summary_statistics()

            logger.info(f"\n" + "="*70)
            logger.info(f"CLUSTERING PIPELINE SUMMARY")
            logger.info(f"="*70)
            logger.info(f"Total Records Processed: {summary['total_records']:,}")
            logger.info(f"\nDBSCAN Results:")
            logger.info(f"  - Number of clusters: {summary['dbscan']['n_clusters']}")
            logger.info(f"  - Number of noise points: {summary['dbscan']['n_noise']}")
            logger.info(f"\nHDBSCAN Results:")
            logger.info(f"  - Number of clusters: {summary['hdbscan']['n_clusters']}")
            logger.info(f"  - Number of noise points: {summary['hdbscan']['n_noise']}")
            if quality:
                logger.info(f"  - DBCV score: {quality['dbcv_score']:.4f}")
            logger.info(f"="*70)

            return {
                'status': 'SUCCESS',
                'summary': summary,
                'total_records': summary['total_records'],
                'clustering_quality': quality,
            }
        
        except Exception as e:
            logger.error(f"Pipeline execution failed: {e}")
            return {'status': 'FAILED', 'error': str(e)}


def run_earthquake_clustering(**context) -> Dict:
    logger.info(f"Starting earthquake clustering task...")
    
    clusterer = HDBSCANEarthquakeClusterer(
        postgres_host='postgres',
        postgres_user='postgres',
        postgres_password='seismo123',
        postgres_db='seismo_sphere',
        dbscan_eps=0.5,
        dbscan_min_samples=5,
        max_noise_ratio=0.35,
        srid=4326,
        batch_size=1000
    )
    
    result = clusterer.run_full_pipeline()
    
    if 'ti' in context:
        context['ti'].xcom_push(key='clustering_result', value=result)
    
    logger.info(f"Earthquake clustering task completed with status: {result.get('status')}")
    
    return result
