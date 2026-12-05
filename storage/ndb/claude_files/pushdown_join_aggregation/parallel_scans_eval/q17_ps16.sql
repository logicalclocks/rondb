PARALLEL_SCANS = 16
WITH part_avg AS (
  SELECT pt.p_partkey AS pk, AVG(l2.l_quantity) AS aq
  FROM part AS pt
  JOIN lineitem AS l2 ON l2.l_partkey = pt.p_partkey
  WHERE pt.p_brand = 'Brand#23' AND pt.p_container = 'MED BOX'
  GROUP BY pt.p_partkey)
SELECT l.l_orderkey, l.l_linenumber, SUM(l.l_extendedprice) AS price
FROM part AS p
JOIN lineitem AS l ON l.l_partkey = p.p_partkey
JOIN part_avg ON part_avg.pk = l.l_partkey
WHERE p.p_brand = 'Brand#23' AND p.p_container = 'MED BOX'
GROUP BY l.l_orderkey, l.l_linenumber
HAVING MAX(5 * l.l_quantity - part_avg.aq) < 0;
