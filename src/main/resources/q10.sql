SELECT c_id, c_name, revenue, c_balance, n_name, c_address, c_phone, c_comment, rank_no
FROM (
    SELECT totals.*,
           ROW_NUMBER() OVER (ORDER BY revenue DESC, c_id ASC) AS rank_no
    FROM (
        SELECT c.c_id, c.c_name,
               SUM(l.price * (CAST(1 AS DECIMAL(3,2)) - l.discount)) AS revenue,
               c.c_balance, n.n_name, c.c_address, c.c_phone, c.c_comment
        FROM q_orders AS o
        JOIN q_lines AS l ON l.l_order = o.o_id
        JOIN q_customers AS c ON o.o_customer = c.c_id
        JOIN q_nations AS n ON c.c_nation = n.n_id
        WHERE l.return_flag = 'R'
          AND o.order_day >= DATE '%1$s'
          AND o.order_day < DATE '%1$s' + INTERVAL '3' MONTH
        GROUP BY c.c_id, c.c_name, c.c_balance, n.n_name,
                 c.c_address, c.c_phone, c.c_comment
    ) AS totals
) AS ranked
WHERE rank_no <= 20
