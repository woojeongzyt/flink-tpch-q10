SELECT c.c_id, c.c_name,
       SUM(l.price * (1.00 - l.discount)) AS revenue,
       c.c_balance, n.n_name, c.c_address, c.c_phone, c.c_comment
FROM q_customers AS c
JOIN q_nations AS n ON n.n_id = c.c_nation
JOIN q_orders AS o ON o.o_customer = c.c_id
JOIN q_lines AS l ON l.l_order = o.o_id
WHERE l.return_flag = 'R'
  AND o.order_day >= DATE '1993-10-01'
  AND o.order_day < DATE '1994-01-01'
GROUP BY c.c_id, c.c_name, c.c_balance, n.n_name,
         c.c_address, c.c_phone, c.c_comment
ORDER BY revenue DESC, c.c_id ASC
FETCH FIRST 20 ROWS ONLY
