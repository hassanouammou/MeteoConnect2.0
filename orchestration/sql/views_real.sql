-- Vues qui exposent les VRAIES donnees (tables atmos_*) sous les noms que
-- le dashboard Grafana utilise deja. A lancer apres le premier chargement.
-- Remplace les anciennes tables de donnees fictives du meme nom.

DO $$
DECLARE
  n text;
  k text;
BEGIN
  FOREACH n IN ARRAY ARRAY['stations','gold_mesures_horaires','gold_previsions','gold_capteurs_statut'] LOOP
    k := NULL;
    SELECT c.relkind::text INTO k
    FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
    WHERE s.nspname = 'public' AND c.relname = n;
    IF k = 'r' THEN
      EXECUTE format('DROP TABLE public.%I CASCADE', n);
    ELSIF k = 'v' THEN
      EXECUTE format('DROP VIEW public.%I CASCADE', n);
    END IF;
  END LOOP;
END $$;

CREATE VIEW stations AS
SELECT station_id,
       COALESCE(station_name, station_id) AS nom,
       latitude  AS lat,
       longitude AS lon
FROM atmos_stations
WHERE latitude IS NOT NULL AND longitude IS NOT NULL;

CREATE VIEW gold_mesures_horaires AS
SELECT station_id,
       "hour" AS ts,
       avg_temperature AS temperature,
       avg_humidity    AS humidity,
       NULL::double precision AS pressure
FROM atmos_hourly;

CREATE VIEW gold_previsions AS
SELECT station_id,
       target_time AS ts,
       prediction  AS temp_prevue,
       label       AS temp_reelle
FROM atmos_forecast;

CREATE VIEW gold_capteurs_statut AS
SELECT s.station_id,
       CASE
         WHEN s.valid_measurements = 0 THEN 'SANS_DONNEE'
         WHEN s.valid_measurements > 0 AND s.total_measurements >= 5
              AND s.anomalous_percent >= 20 THEN 'A_VERIFIER'
         ELSE 'SOUS_SEUIL'
       END AS statut,
       CASE
         WHEN s.valid_measurements = 0 THEN 'Aucune mesure valide après contrôle qualité'
         WHEN s.valid_measurements > 0 AND s.total_measurements >= 5
              AND s.anomalous_percent >= 20
           THEN s.anomalous_measurements || ' anomalie(s) sur ' ||
                s.total_measurements || ' mesures (' || s.anomalous_percent || '%)'
         ELSE s.anomalous_measurements || ' anomalie(s) sur ' ||
              s.total_measurements || ' mesures (' || s.anomalous_percent ||
              '%), sous le seuil d''alerte'
       END AS raison,
       (SELECT max(h."hour") FROM atmos_hourly h WHERE h.station_id = s.station_id) AS derniere_mesure
FROM atmos_station_stats s
JOIN stations r USING (station_id);