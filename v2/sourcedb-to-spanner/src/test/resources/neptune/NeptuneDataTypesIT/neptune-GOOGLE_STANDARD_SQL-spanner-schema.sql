CREATE TABLE Person (
  id STRING(MAX) NOT NULL,
  name STRING(MAX),
  age_byte INT64,
  rank_short INT64,
  score_int INT64,
  visits_long INT64,
  balance_unsigned NUMERIC,
  rating_f32 FLOAT32,
  rating_f64 FLOAT64,
  active BOOL,
  external_uuid UUID,
  avatar_bytes BYTES(MAX),
  birth_date DATE,
  created_at TIMESTAMP,
  duration_str STRING(MAX),
  location_wkt STRING(MAX),
  tags ARRAY<STRING(MAX)>,
  scores ARRAY<INT64>,
  embedding ARRAY<FLOAT32>(vector_length=>3),
  metadata JSON,
  properties JSON
) PRIMARY KEY (id);

CREATE TABLE Organization (
  id STRING(MAX) NOT NULL,
  org_name STRING(MAX),
  founded_year STRING(MAX),
  founded_at TIMESTAMP,
  properties JSON
) PRIMARY KEY (id);

CREATE TABLE KNOWS (
  id STRING(MAX) NOT NULL,
  from_id STRING(MAX) NOT NULL,
  to_id STRING(MAX) NOT NULL,
  since INT64,
  strength FLOAT64,
  verified BOOL,
  created_at TIMESTAMP,
  properties JSON,
  CONSTRAINT fk_knows_from FOREIGN KEY (from_id) REFERENCES Person (id),
  CONSTRAINT fk_knows_to FOREIGN KEY (to_id) REFERENCES Person (id)
) PRIMARY KEY (id);

CREATE TABLE WORKS_AT (
  id STRING(MAX) NOT NULL,
  from_id STRING(MAX) NOT NULL,
  to_id STRING(MAX) NOT NULL,
  role STRING(MAX),
  start_date DATE,
  properties JSON,
  CONSTRAINT fk_works_at_from FOREIGN KEY (from_id) REFERENCES Person (id),
  CONSTRAINT fk_works_at_to FOREIGN KEY (to_id) REFERENCES Organization (id)
) PRIMARY KEY (id);

CREATE PROPERTY GRAPH SocialGraph
  NODE TABLES (
    Person KEY (id),
    Organization KEY (id)
  )
  EDGE TABLES (
    KNOWS
      KEY (id)
      SOURCE KEY (from_id) REFERENCES Person (id)
      DESTINATION KEY (to_id) REFERENCES Person (id),
    WORKS_AT
      KEY (id)
      SOURCE KEY (from_id) REFERENCES Person (id)
      DESTINATION KEY (to_id) REFERENCES Organization (id)
  );
