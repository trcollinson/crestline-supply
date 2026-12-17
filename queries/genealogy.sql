-- Lot genealogy (M6): a lot of steel traced both ways, from the ERP alone.
--
-- Forward, from a bad lot: which jobs were cut from it, what parts they
-- made, and which orders and customers they went to. Backward, from a
-- customer's complaint about a part: which jobs made it, which lots they
-- were cut from, the heat and supplier behind each lot, and the lot's
-- siblings (other lots the same supplier shipped from the same heat, which
-- may share its problem).
--
-- The link that makes both possible is JobMaterialLots: the laser operator
-- writes each sheet's lot tag on the job's traveler, and the ERP records
-- them when the job's laser operation posts. JobMaterials alone says only
-- that a job was issued CRS-14 at release, not which lot it got; the last
-- view here is what that leaves a person to go on.
--
-- One file, both engines. What is asked comes in through one view,
-- trace_ask, with placeholders the runner fills in (an empty one asks
-- for everything), the way the morning brief sets its morning.


-- Every lot and every job cut from it, with the job's part, order, and
-- customer. One row per lot and job; a job cut from two lots has two.
create or replace view lot_jobs as
select l.lotnum                 as lot_num,
       l.partnum                as material_id,
       l.heatnum                as heat_num,
       l.supplier               as supplier,
       jl.jobnum                as job_num,
       jl.issuedqty             as lot_lb,          -- the job's issued lb from this lot
       j.partnum                as part_num,
       j.revisionnum            as revision_num,
       j.prodqty                as prod_qty,
       j.releasedate            as release_date,
       j.reqduedate             as due_date,
       j.jobcomplete            as job_complete,
       j.ordernum               as order_num,
       j.orderline              as order_line,
       o.customercode           as customer_code,
       c.name                   as customer_name
from erp_material_lots l
join erp_job_material_lots jl on jl.lotnum = l.lotnum
join erp_jobs j               on j.jobnum = jl.jobnum
join erp_sales_orders o       on o.ordernum = j.ordernum
join erp_customers c          on c.customercode = o.customercode;


-- Sibling lots: other lots from the same supplier and heat. A heat is one
-- melt at the mill; a service center cuts it into several lots, and a
-- problem in the heat is in all of them. Heat numbers are the mill's, so
-- two suppliers could print the same one for different steel: match both.
create or replace view lot_siblings as
select l.lotnum      as lot_num,
       s.lotnum      as sibling_lot_num,
       s.receivedat_utc as sibling_received_at_utc
from erp_material_lots l
join erp_material_lots s
  on s.heatnum = l.heatnum
 and s.supplier = l.supplier
 and s.lotnum <> l.lotnum;


-- What is being asked. Forward: a lot. Backward: a customer and a part,
-- and optionally the due dates of the jobs they received. (The casts to
-- varchar: Athena won't keep a view whose column is an empty literal's
-- type, a text of length 0.)
create or replace view trace_ask as
select cast(nullif('${lot}', '') as varchar)      as lot_num,
       cast(nullif('${customer}', '') as varchar) as customer_code,
       cast(nullif('${part}', '') as varchar)     as part_num,
       cast(nullif('${from_date}', '') as date)   as from_date,
       cast(nullif('${to_date}', '') as date)     as to_date
from (values (1)) as one (x);


-- Forward: every job, part, order, and customer the asked lot went into.
create or replace view trace_forward as
select lj.*
from lot_jobs lj
cross join trace_ask a
where lj.lot_num = a.lot_num;


-- Backward: every job that made the asked part for the asked customer, each
-- lot it was cut from, that lot's heat and supplier, and its siblings (one
-- row per sibling; none, if the heat went into one lot only).
create or replace view trace_backward as
select lj.customer_code,
       lj.customer_name,
       lj.part_num,
       lj.job_num,
       lj.due_date,
       lj.lot_num,
       lj.heat_num,
       lj.supplier,
       s.sibling_lot_num
from lot_jobs lj
cross join trace_ask a
left join lot_siblings s on s.lot_num = lj.lot_num
where lj.customer_code = a.customer_code
  and lj.part_num = a.part_num
  and (a.from_date is null or lj.due_date >= a.from_date)
  and (a.to_date is null or lj.due_date <= a.to_date);


-- The ERP without lots: what a quality manager has to go on. JobMaterials
-- says a job was issued the lot's material at release, and the ERP knows
-- when each lot was received, so the best guess is the jobs of that
-- material released while the lot was the newest on the rack: from the
-- day it arrived to the day the next lot of the material did. Material is
-- issued at release, days before the laser cuts it, and the rack is cut
-- oldest first, so the guess misses jobs and takes in others.
--
-- Receipts land on 1st shift (07:30 to 14:00 plant time, 13:30 to 21:00
-- UTC), so a receipt's UTC date is its plant date.
create or replace view erp_only_suspects as
with receipts as (
    select lotnum   as lot_num,
           partnum  as material_id,
           cast(receivedat_utc as date) as received_on,
           lead(cast(receivedat_utc as date)) over (
               partition by partnum order by receivedat_utc, lotnum
           ) as next_received_on
    from erp_material_lots
)
select r.lot_num,
       j.jobnum      as job_num,
       j.releasedate as release_date
from receipts r
cross join trace_ask a
join erp_job_materials m on m.mtlpartnum = r.material_id
join erp_jobs j          on j.jobnum = m.jobnum
where r.lot_num = a.lot_num
  and j.jobreleased
  and j.releasedate >= r.received_on
  and (r.next_received_on is null or j.releasedate < r.next_received_on);


select * from trace_forward order by job_num;
