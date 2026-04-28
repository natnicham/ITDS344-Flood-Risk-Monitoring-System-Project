USE flood_dw;

-- Top 10 risk provinces
SELECT *
FROM province_risk_summary
ORDER BY max_risk_score DESC
LIMIT 10;


-- High risk districts
SELECT
Province,
risk_date,
risk_score,
risk_level,
max_rainfall_24hr,
max_dam_storage
FROM fact_flood_risk
WHERE risk_level in ('HIGH','CRITICAL')
ORDER BY risk_score DESC
LIMIT 10;


-- Dam stress indicators
SELECT
Province,
AVG(max_dam_storage) avg_storage,
MAX(max_rainfall_24hr) max_rainfall,
AVG(risk_score) avg_risk
FROM fact_flood_risk
GROUP BY Province
ORDER BY avg_risk DESC
LIMIT 10;