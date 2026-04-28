USE flood_dw;

DROP TABLE IF EXISTS fact_flood_risk;

CREATE TABLE fact_flood_risk AS
SELECT *
FROM fact_flood_risk_ext;


DROP TABLE IF EXISTS province_risk_summary;

CREATE TABLE province_risk_summary AS
SELECT
Province,
MAX(risk_score) max_risk_score,
AVG(risk_score) avg_risk_score,
SUM(CASE WHEN risk_level='CRITICAL' THEN 1 ELSE 0 END) critical_days,
SUM(CASE WHEN risk_level='HIGH' THEN 1 ELSE 0 END) high_days
FROM fact_flood_risk
GROUP BY Province;