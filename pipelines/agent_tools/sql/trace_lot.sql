-- trace_lot: every job the ERP says was cut from one lot of steel, with the
-- job's part, due date, order, and customer (queries/genealogy.sql's lot_jobs).
-- Parameter: lot_num.
select lot_num,
       material_id,
       heat_num,
       supplier,
       job_num,
       part_num,
       revision_num,
       prod_qty,
       cast(release_date as varchar)  as release_date,
       cast(due_date as varchar)      as due_date,
       job_complete,
       order_num,
       customer_code,
       customer_name,
       lot_lb
from lot_jobs
where lot_num = ?
order by job_num
limit 201
