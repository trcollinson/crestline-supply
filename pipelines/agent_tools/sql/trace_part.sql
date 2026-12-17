-- trace_part: a customer's part traced back: every job that made it for
-- them with a due date in the window, each lot it was cut from, that lot's
-- heat and supplier, and its sibling lots (one row per sibling; none if
-- the heat went into one lot). queries/genealogy.sql's trace_backward,
-- with the ask as parameters: customer_code, part_num, from_date, to_date.
select lj.customer_code,
       lj.customer_name,
       lj.part_num,
       lj.job_num,
       cast(lj.due_date as varchar)  as due_date,
       lj.lot_num,
       lj.heat_num,
       lj.supplier,
       s.sibling_lot_num
from lot_jobs lj
left join lot_siblings s on s.lot_num = lj.lot_num
where lj.customer_code = ?
  and lj.part_num = ?
  and lj.due_date between cast(? as date) and cast(? as date)
order by lj.due_date, lj.job_num, lj.lot_num, s.sibling_lot_num
limit 201
