-- lot_siblings: the other lots the same supplier shipped from the same heat
-- (queries/genealogy.sql's lot_siblings). Parameter: lot_num.
select sibling_lot_num
from lot_siblings
where lot_num = ?
order by sibling_lot_num
limit 201
