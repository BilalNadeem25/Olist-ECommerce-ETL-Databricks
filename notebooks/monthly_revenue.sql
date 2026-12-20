SELECT CONCAT(d.year, '-', LPAD(CAST(d.month AS STRING), 2, '0')) AS purchase_month, 
       SUM(price) AS total_revenue, 
       SUM(freight_value) AS total_freight,
       SUM(price + freight_value) AS total_revenue_and_freight 
FROM `olist-gold`.fact_order_items f
LEFT JOIN `olist-gold`.dim_date d
ON f.purchase_date = d.date_id
GROUP BY purchase_month
ORDER BY purchase_month;