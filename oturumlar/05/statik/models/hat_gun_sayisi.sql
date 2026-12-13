-- Hat başına kayıtlı gün sayısı
select hat, count(gun) as gun_sayisi
from {{ ref('hat_gunluk_ornek') }}
group by hat
